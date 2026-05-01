import json
import os
import sqlite3
import logging
from datetime import date
from contextlib import contextmanager

from flask import Flask, render_template, jsonify, request
import requests as http_requests
from apscheduler.schedulers.background import BackgroundScheduler

app = Flask(__name__)

DB_PATH = os.environ.get('DB_PATH', '/data/pricing.db')
FETCH_HOUR = int(os.environ.get('FETCH_HOUR', '8'))
FETCH_MINUTE = int(os.environ.get('FETCH_MINUTE', '0'))
REQUEST_TIMEOUT = int(os.environ.get('REQUEST_TIMEOUT', '15'))

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)


@contextmanager
def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=WAL')
    conn.execute('PRAGMA foreign_keys=ON')
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    os.makedirs(os.path.dirname(DB_PATH) or '.', exist_ok=True)
    with get_db() as conn:
        conn.executescript('''
            CREATE TABLE IF NOT EXISTS sites (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                url TEXT NOT NULL UNIQUE,
                is_primary INTEGER DEFAULT 0,
                created_at TEXT DEFAULT (datetime('now','localtime'))
            );
            CREATE TABLE IF NOT EXISTS model_prices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                site_id INTEGER NOT NULL,
                fetch_date TEXT NOT NULL,
                model_name TEXT NOT NULL,
                model_ratio REAL DEFAULT 0,
                completion_ratio REAL DEFAULT 0,
                cache_ratio REAL DEFAULT 0,
                create_cache_ratio REAL DEFAULT 0,
                model_price REAL DEFAULT 0,
                quota_type INTEGER DEFAULT 0,
                enable_groups TEXT DEFAULT '[]',
                tags TEXT DEFAULT '',
                vendor_name TEXT DEFAULT '',
                FOREIGN KEY (site_id) REFERENCES sites(id) ON DELETE CASCADE,
                UNIQUE(site_id, fetch_date, model_name)
            );
            CREATE TABLE IF NOT EXISTS group_ratios (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                site_id INTEGER NOT NULL,
                fetch_date TEXT NOT NULL,
                group_name TEXT NOT NULL,
                ratio REAL NOT NULL,
                FOREIGN KEY (site_id) REFERENCES sites(id) ON DELETE CASCADE,
                UNIQUE(site_id, fetch_date, group_name)
            );
            CREATE TABLE IF NOT EXISTS fetch_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                site_id INTEGER NOT NULL,
                fetched_at TEXT DEFAULT (datetime('now','localtime')),
                success INTEGER NOT NULL,
                error_message TEXT,
                model_count INTEGER DEFAULT 0,
                group_count INTEGER DEFAULT 0,
                FOREIGN KEY (site_id) REFERENCES sites(id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS model_excludes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pattern TEXT NOT NULL UNIQUE,
                created_at TEXT DEFAULT (datetime('now','localtime'))
            );
        ''')
        for col in ('auth_user', 'auth_pass', 'site_type', 'auth_ok'):
            try:
                conn.execute(f'ALTER TABLE sites ADD COLUMN {col} TEXT DEFAULT ""')
            except Exception:
                pass


def normalize_url(url):
    url = url.strip().rstrip('/')
    if not url.startswith(('http://', 'https://')):
        url = 'https://' + url
    return url


def detect_site_name(url):
    try:
        resp = http_requests.get(f"{url}/api/status", timeout=REQUEST_TIMEOUT, headers={
            'User-Agent': 'PricingMonitor/1.0',
        })
        resp.raise_for_status()
        data = resp.json()
        name = data.get('data', {}).get('system_name', '').strip()
        if name:
            return name
    except Exception:
        pass
    try:
        from urllib.parse import urlparse
        host = urlparse(url).hostname or url
        return host
    except Exception:
        return url


def site_login_newapi(session, url, username, password):
    try:
        body = json.dumps({'username': username, 'password': password}, ensure_ascii=False).encode('utf-8')
        resp = session.post(f"{url}/api/user/login", data=body,
            timeout=REQUEST_TIMEOUT, headers={
                'Content-Type': 'application/json; charset=utf-8',
            })
        resp.raise_for_status()
        data = resp.json()
        if data.get('success'):
            logger.info("Login success (new-api) for %s as %s", url, username)
            return True
        logger.warning("Login failed (new-api) for %s: %s", url, data.get('message', ''))
    except Exception as e:
        logger.warning("Login error (new-api) for %s: %s", url, e)
    return False


def site_login_sub2api(session, url, email, password):
    try:
        body = json.dumps({'email': email, 'password': password}, ensure_ascii=False).encode('utf-8')
        resp = session.post(f"{url}/api/v1/auth/login", data=body,
            timeout=REQUEST_TIMEOUT, headers={
                'Content-Type': 'application/json; charset=utf-8',
            })
        data = resp.json()
        if data.get('code') == 0 and data.get('data'):
            token = data['data'].get('access_token', '')
            if token:
                session.headers['Authorization'] = f'Bearer {token}'
                logger.info("Login success (sub2api) for %s as %s", url, email)
                return True
        logger.warning("Login failed (sub2api) for %s: %s", url, data.get('message', ''))
    except Exception as e:
        logger.warning("Login error (sub2api) for %s: %s", url, e)
    return False


def fetch_sub2api_pricing(site_id, url, auth_user='', auth_pass=''):
    today = date.today().isoformat()

    session = http_requests.Session()
    session.headers['User-Agent'] = 'PricingMonitor/1.0'

    if auth_user and auth_pass:
        ok = site_login_sub2api(session, url, auth_user, auth_pass)
        with get_db() as conn:
            conn.execute('UPDATE sites SET auth_ok=? WHERE id=?', ('1' if ok else '0', site_id))
        if not ok:
            with get_db() as conn:
                conn.execute('INSERT INTO fetch_logs (site_id,success,error_message) VALUES (?,0,?)',
                             (site_id, '登录失败'))
            return False, '登录失败'
    else:
        with get_db() as conn:
            conn.execute('INSERT INTO fetch_logs (site_id,success,error_message) VALUES (?,0,?)',
                         (site_id, 'sub2api 需要配置账号密码'))
        return False, 'sub2api 需要配置账号密码'

    try:
        # Fetch groups
        resp_groups = session.get(f"{url}/api/v1/groups/available", timeout=REQUEST_TIMEOUT)
        resp_groups.raise_for_status()
        groups_data = resp_groups.json()
        groups_list = groups_data.get('data', []) or []

        # Fetch group rates
        resp_rates = session.get(f"{url}/api/v1/groups/rates", timeout=REQUEST_TIMEOUT)
        resp_rates.raise_for_status()
        rates_data = resp_rates.json()
        rates_map = rates_data.get('data', {}) or {}

        # Fetch channels/available (may be empty if feature disabled)
        models = []
        try:
            resp_ch = session.get(f"{url}/api/v1/channels/available", timeout=REQUEST_TIMEOUT)
            resp_ch.raise_for_status()
            ch_data = resp_ch.json()
            channels = ch_data.get('data', []) or []

            seen = set()
            for ch in channels:
                for plat in ch.get('platforms', []):
                    for sm in plat.get('supported_models', []):
                        mname = sm.get('name', '')
                        if not mname or mname in seen:
                            continue
                        seen.add(mname)
                        pricing = sm.get('pricing') or {}
                        groups_for_model = [g.get('name', '') for g in plat.get('groups', [])]
                        input_price = pricing.get('input_price') or 0
                        output_price = pricing.get('output_price') or 0
                        models.append({
                            'model_name': mname,
                            'model_ratio': input_price,
                            'completion_ratio': (output_price / input_price) if input_price else 0,
                            'cache_ratio': pricing.get('cache_read_price') or 0,
                            'create_cache_ratio': pricing.get('cache_write_price') or 0,
                            'model_price': pricing.get('per_request_price') or 0,
                            'quota_type': 1 if pricing.get('billing_mode') == 'per_request' else 0,
                            'enable_groups': groups_for_model,
                            'tags': pricing.get('billing_mode', ''),
                            'vendor_name': plat.get('platform', ''),
                        })
        except Exception as e:
            logger.info("sub2api channels/available not available for %s: %s", url, e)

        # Build group ratios
        group_ratio = {}
        for g in groups_list:
            gname = g.get('name', '')
            gid = g.get('id')
            if not gname:
                continue
            ratio = rates_map.get(str(gid), g.get('rate_multiplier', 1))
            if ratio is None:
                ratio = g.get('rate_multiplier', 1)
            group_ratio[gname] = ratio

        with get_db() as conn:
            conn.execute('DELETE FROM model_prices WHERE site_id=? AND fetch_date=?', (site_id, today))
            conn.execute('DELETE FROM group_ratios WHERE site_id=? AND fetch_date=?', (site_id, today))

            for m in models:
                conn.execute('''
                    INSERT INTO model_prices
                    (site_id,fetch_date,model_name,model_ratio,completion_ratio,
                     cache_ratio,create_cache_ratio,model_price,quota_type,
                     enable_groups,tags,vendor_name)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                ''', (
                    site_id, today, m['model_name'],
                    m['model_ratio'], m['completion_ratio'],
                    m['cache_ratio'], m['create_cache_ratio'],
                    m['model_price'], m['quota_type'],
                    json.dumps(m['enable_groups'], ensure_ascii=False),
                    m['tags'], m['vendor_name'],
                ))

            for gname, ratio in group_ratio.items():
                conn.execute(
                    'INSERT INTO group_ratios (site_id,fetch_date,group_name,ratio) VALUES (?,?,?,?)',
                    (site_id, today, gname, ratio),
                )

            conn.execute(
                'INSERT INTO fetch_logs (site_id,success,model_count,group_count) VALUES (?,1,?,?)',
                (site_id, len(models), len(group_ratio)),
            )

        logger.info("Fetched sub2api site %s (%s): %d models, %d groups", site_id, url, len(models), len(group_ratio))
        return True, None

    except Exception as e:
        error = str(e)[:200]
        with get_db() as conn:
            conn.execute('INSERT INTO fetch_logs (site_id,success,error_message) VALUES (?,0,?)',
                         (site_id, error))
        logger.warning("Failed to fetch sub2api site %s (%s): %s", site_id, url, error)
        return False, error


def parse_old_format(payload):
    """Parse old-style pricing: data is a dict with model_group, model_completion_ratio, etc."""
    inner = payload['data']
    completion_ratios = inner.get('model_completion_ratio', {})
    model_info = inner.get('model_info', {})
    group_special = inner.get('group_special', {})
    model_groups = inner.get('model_group', {})

    default_group = model_groups.get('default', {})
    default_prices = default_group.get('ModelPrice', {})

    models = []
    seen = set()
    for model_name, mp in default_prices.items():
        seen.add(model_name)
        info = model_info.get(model_name, {})
        groups = group_special.get(model_name, [])
        models.append({
            'model_name': model_name,
            'model_ratio': mp.get('price', 0),
            'completion_ratio': completion_ratios.get(model_name, 1),
            'cache_ratio': 0,
            'create_cache_ratio': 0,
            'model_price': mp.get('price', 0) if mp.get('priceType') == 1 else 0,
            'quota_type': mp.get('priceType', 0),
            'enable_groups': groups if isinstance(groups, list) else [],
            'tags': ', '.join(info.get('tags', [])) if isinstance(info.get('tags'), list) else '',
            'vendor_name': info.get('supplier', ''),
        })

    for gname, gdata in model_groups.items():
        if gname == 'default':
            continue
        gmp = gdata.get('ModelPrice', {})
        for model_name, mp in gmp.items():
            if model_name in seen:
                continue
            seen.add(model_name)
            info = model_info.get(model_name, {})
            groups = group_special.get(model_name, [])
            models.append({
                'model_name': model_name,
                'model_ratio': mp.get('price', 0),
                'completion_ratio': completion_ratios.get(model_name, 1),
                'cache_ratio': 0,
                'create_cache_ratio': 0,
                'model_price': mp.get('price', 0) if mp.get('priceType') == 1 else 0,
                'quota_type': mp.get('priceType', 0),
                'enable_groups': groups if isinstance(groups, list) else [],
                'tags': ', '.join(info.get('tags', [])) if isinstance(info.get('tags'), list) else '',
                'vendor_name': info.get('supplier', ''),
            })

    group_ratio = {}
    for gname, gdata in model_groups.items():
        group_ratio[gname] = gdata.get('GroupRatio', 1)

    return models, group_ratio


def fetch_site_pricing(site_id, url, auth_user='', auth_pass=''):
    today = date.today().isoformat()
    pricing_url = f"{url}/api/pricing"

    session = http_requests.Session()
    session.headers['User-Agent'] = 'PricingMonitor/1.0'

    if auth_user and auth_pass:
        ok = site_login_newapi(session, url, auth_user, auth_pass)
        with get_db() as conn:
            conn.execute('UPDATE sites SET auth_ok=? WHERE id=?', ('1' if ok else '0', site_id))
        if not ok:
            logger.warning("Login failed for %s, fetching without auth", url)

    try:
        resp = session.get(pricing_url, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()

        if not data.get('success'):
            raise Exception(data.get('message', '接口返回 success=false'))

        raw_data = data.get('data', [])
        is_old_format = isinstance(raw_data, dict)

        if is_old_format:
            models, group_ratio = parse_old_format(data)
        else:
            vendors = {v['id']: v.get('name', '') for v in data.get('vendors', [])}
            models = []
            for m in raw_data:
                models.append({
                    'model_name': m['model_name'],
                    'model_ratio': m.get('model_ratio', 0),
                    'completion_ratio': m.get('completion_ratio', 0),
                    'cache_ratio': m.get('cache_ratio', 0),
                    'create_cache_ratio': m.get('create_cache_ratio', 0),
                    'model_price': m.get('model_price', 0),
                    'quota_type': m.get('quota_type', 0),
                    'enable_groups': m.get('enable_groups', []),
                    'tags': m.get('tags', ''),
                    'vendor_name': vendors.get(m.get('vendor_id'), ''),
                })
            group_ratio = data.get('group_ratio', {}) or {}

        with get_db() as conn:
            conn.execute('DELETE FROM model_prices WHERE site_id=? AND fetch_date=?', (site_id, today))
            conn.execute('DELETE FROM group_ratios WHERE site_id=? AND fetch_date=?', (site_id, today))

            for m in models:
                conn.execute('''
                    INSERT INTO model_prices
                    (site_id,fetch_date,model_name,model_ratio,completion_ratio,
                     cache_ratio,create_cache_ratio,model_price,quota_type,
                     enable_groups,tags,vendor_name)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                ''', (
                    site_id, today, m['model_name'],
                    m['model_ratio'],
                    m['completion_ratio'],
                    m['cache_ratio'],
                    m['create_cache_ratio'],
                    m['model_price'],
                    m['quota_type'],
                    json.dumps(m['enable_groups'], ensure_ascii=False),
                    m['tags'],
                    m['vendor_name'],
                ))

            for gname, ratio in group_ratio.items():
                conn.execute(
                    'INSERT INTO group_ratios (site_id,fetch_date,group_name,ratio) VALUES (?,?,?,?)',
                    (site_id, today, gname, ratio),
                )

            conn.execute(
                'INSERT INTO fetch_logs (site_id,success,model_count,group_count) VALUES (?,1,?,?)',
                (site_id, len(models), len(group_ratio)),
            )

        logger.info("Fetched site %s (%s): %d models, %d groups%s",
                     site_id, url, len(models), len(group_ratio),
                     ' (old format)' if is_old_format else '')
        return True, None

    except http_requests.exceptions.Timeout:
        error = '请求超时'
    except http_requests.exceptions.ConnectionError:
        error = '无法连接'
    except http_requests.exceptions.HTTPError as e:
        if e.response is not None and e.response.status_code == 403:
            error = '接口未开放 (403)'
        elif e.response is not None:
            error = f'HTTP {e.response.status_code}'
        else:
            error = str(e)[:200]
    except json.JSONDecodeError:
        error = '返回数据格式错误'
    except Exception as e:
        error = str(e)[:200]

    with get_db() as conn:
        conn.execute(
            'INSERT INTO fetch_logs (site_id,success,error_message) VALUES (?,0,?)',
            (site_id, error),
        )

    logger.warning("Failed to fetch site %s (%s): %s", site_id, url, error)
    return False, error


def dispatch_fetch(site_id, url, auth_user, auth_pass, site_type):
    if site_type == 'sub2api':
        return fetch_sub2api_pricing(site_id, url, auth_user, auth_pass)
    return fetch_site_pricing(site_id, url, auth_user, auth_pass)


def fetch_all_sites():
    logger.info("Starting fetch for all sites")
    with get_db() as conn:
        sites = conn.execute('SELECT id, url, auth_user, auth_pass, site_type FROM sites').fetchall()
    results = []
    for site in sites:
        success, error = dispatch_fetch(site['id'], site['url'], site['auth_user'] or '', site['auth_pass'] or '', site['site_type'] or '')
        results.append({'site_id': site['id'], 'success': success, 'error': error})
    logger.info("Fetch complete: %d sites", len(results))
    return results


# ── Routes ────────────────────────────────────────────

@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/sites', methods=['GET'])
def list_sites():
    with get_db() as conn:
        sites = conn.execute('''
            SELECT s.*,
                (SELECT fetched_at FROM fetch_logs WHERE site_id=s.id AND success=1
                 ORDER BY fetched_at DESC LIMIT 1) as last_success,
                (SELECT fetched_at FROM fetch_logs WHERE site_id=s.id
                 ORDER BY fetched_at DESC LIMIT 1) as last_attempt,
                (SELECT success FROM fetch_logs WHERE site_id=s.id
                 ORDER BY fetched_at DESC LIMIT 1) as last_status,
                (SELECT error_message FROM fetch_logs WHERE site_id=s.id AND success=0
                 ORDER BY fetched_at DESC LIMIT 1) as last_error
            FROM sites s ORDER BY is_primary DESC, id ASC
        ''').fetchall()
    result = []
    for s in sites:
        s = dict(s)
        s['has_auth'] = bool(s.get('auth_user') and s.get('auth_pass'))
        s.pop('auth_pass', None)
        result.append(s)
    return jsonify(result)


@app.route('/api/sites', methods=['POST'])
def add_site():
    data = request.json or {}
    name = data.get('name', '').strip()
    url = normalize_url(data.get('url', ''))
    is_primary = 1 if data.get('is_primary') else 0
    auth_user = data.get('auth_user', '').strip()
    auth_pass = data.get('auth_pass', '').strip()
    site_type = data.get('site_type', '').strip() or 'newapi'

    if not url:
        return jsonify({'success': False, 'message': 'URL不能为空'}), 400

    if not name:
        name = detect_site_name(url)

    try:
        with get_db() as conn:
            if is_primary:
                conn.execute('UPDATE sites SET is_primary=0')
            conn.execute('INSERT INTO sites (name,url,is_primary,auth_user,auth_pass,site_type) VALUES (?,?,?,?,?,?)',
                         (name, url, is_primary, auth_user, auth_pass, site_type))
            site_id = conn.execute('SELECT last_insert_rowid()').fetchone()[0]

        success, error = dispatch_fetch(site_id, url, auth_user, auth_pass, site_type)
        msg = '站点已添加' + ('，数据获取成功' if success else f'，但数据获取失败: {error}')
        return jsonify({'success': True, 'message': msg, 'fetch_success': success})
    except sqlite3.IntegrityError:
        return jsonify({'success': False, 'message': '该URL已存在'}), 400


@app.route('/api/sites/<int:site_id>', methods=['DELETE'])
def delete_site(site_id):
    with get_db() as conn:
        conn.execute('DELETE FROM sites WHERE id=?', (site_id,))
    return jsonify({'success': True})


@app.route('/api/sites/<int:site_id>/auth', methods=['PUT'])
def update_site_auth(site_id):
    data = request.json or {}
    auth_user = data.get('auth_user', '').strip()
    auth_pass = data.get('auth_pass', '').strip()

    auth_ok = ''
    if auth_user and auth_pass:
        with get_db() as conn:
            site = conn.execute('SELECT url, site_type FROM sites WHERE id=?', (site_id,)).fetchone()
        if site:
            session = http_requests.Session()
            session.headers['User-Agent'] = 'PricingMonitor/1.0'
            site_type = site['site_type'] or ''
            if site_type == 'sub2api':
                ok = site_login_sub2api(session, site['url'], auth_user, auth_pass)
            else:
                ok = site_login_newapi(session, site['url'], auth_user, auth_pass)
            auth_ok = '1' if ok else '0'

    with get_db() as conn:
        conn.execute('UPDATE sites SET auth_user=?, auth_pass=?, auth_ok=? WHERE id=?',
                     (auth_user, auth_pass, auth_ok, site_id))

    if auth_ok == '1':
        return jsonify({'success': True, 'message': '认证成功'})
    elif auth_ok == '0':
        return jsonify({'success': True, 'message': '认证信息已保存，但登录验证失败'})
    else:
        return jsonify({'success': True, 'message': '认证信息已清除'})


@app.route('/api/sites/<int:site_id>/primary', methods=['PUT'])
def set_primary(site_id):
    with get_db() as conn:
        conn.execute('UPDATE sites SET is_primary=0')
        conn.execute('UPDATE sites SET is_primary=1 WHERE id=?', (site_id,))
    return jsonify({'success': True})


@app.route('/api/fetch', methods=['POST'])
def manual_fetch_all():
    results = fetch_all_sites()
    return jsonify({'success': True, 'results': results})


@app.route('/api/fetch/<int:site_id>', methods=['POST'])
def manual_fetch_one(site_id):
    with get_db() as conn:
        site = conn.execute('SELECT url, auth_user, auth_pass, site_type FROM sites WHERE id=?', (site_id,)).fetchone()
    if not site:
        return jsonify({'success': False, 'message': '站点不存在'}), 404
    success, error = dispatch_fetch(site_id, site['url'], site['auth_user'] or '', site['auth_pass'] or '', site['site_type'] or '')
    return jsonify({'success': success, 'error': error})


@app.route('/api/sites/<int:site_id>/manual-models', methods=['GET'])
def get_manual_models(site_id):
    query_date = request.args.get('date', date.today().isoformat())
    with get_db() as conn:
        rows = conn.execute(
            'SELECT model_name, model_ratio, completion_ratio, model_price, quota_type '
            'FROM model_prices WHERE site_id=? AND fetch_date=? ORDER BY model_name',
            (site_id, query_date),
        ).fetchall()
    return jsonify([dict(r) for r in rows])


@app.route('/api/sites/<int:site_id>/manual-models', methods=['POST'])
def save_manual_models(site_id):
    data = request.json or {}
    models = data.get('models', [])
    query_date = data.get('date', date.today().isoformat())

    with get_db() as conn:
        site = conn.execute('SELECT id FROM sites WHERE id=?', (site_id,)).fetchone()
        if not site:
            return jsonify({'success': False, 'message': '站点不存在'}), 404

        conn.execute('DELETE FROM model_prices WHERE site_id=? AND fetch_date=?', (site_id, query_date))
        for m in models:
            name = m.get('model_name', '').strip()
            if not name:
                continue
            conn.execute('''
                INSERT INTO model_prices
                (site_id,fetch_date,model_name,model_ratio,completion_ratio,model_price,quota_type,enable_groups,tags,vendor_name)
                VALUES (?,?,?,?,?,?,?,?,?,?)
            ''', (
                site_id, query_date, name,
                float(m.get('model_ratio', 0)),
                float(m.get('completion_ratio', 0)),
                float(m.get('model_price', 0)),
                int(m.get('quota_type', 0)),
                '[]', '', '',
            ))

        conn.execute(
            'INSERT INTO fetch_logs (site_id,success,model_count,group_count) VALUES (?,1,?,0)',
            (site_id, len(models)),
        )

    logger.info("Manual save site %s: %d models for %s", site_id, len(models), query_date)
    return jsonify({'success': True, 'message': f'已保存 {len(models)} 个模型'})


@app.route('/api/sites/<int:site_id>/manual-groups', methods=['GET'])
def get_manual_groups(site_id):
    query_date = request.args.get('date', date.today().isoformat())
    with get_db() as conn:
        rows = conn.execute(
            'SELECT group_name, ratio FROM group_ratios WHERE site_id=? AND fetch_date=? ORDER BY group_name',
            (site_id, query_date),
        ).fetchall()
    return jsonify([dict(r) for r in rows])


@app.route('/api/sites/<int:site_id>/manual-groups', methods=['POST'])
def save_manual_groups(site_id):
    data = request.json or {}
    groups = data.get('groups', [])
    query_date = data.get('date', date.today().isoformat())

    with get_db() as conn:
        site = conn.execute('SELECT id FROM sites WHERE id=?', (site_id,)).fetchone()
        if not site:
            return jsonify({'success': False, 'message': '站点不存在'}), 404

        conn.execute('DELETE FROM group_ratios WHERE site_id=? AND fetch_date=?', (site_id, query_date))
        for g in groups:
            name = g.get('group_name', '').strip()
            if not name:
                continue
            conn.execute(
                'INSERT INTO group_ratios (site_id,fetch_date,group_name,ratio) VALUES (?,?,?,?)',
                (site_id, query_date, name, float(g.get('ratio', 1))),
            )

    logger.info("Manual save site %s: %d groups for %s", site_id, len(groups), query_date)
    return jsonify({'success': True, 'message': f'已保存 {len(groups)} 个分组'})


def get_exclude_patterns():
    with get_db() as conn:
        rows = conn.execute('SELECT pattern FROM model_excludes').fetchall()
    return [r['pattern'].lower() for r in rows]


def is_model_excluded(model_name, patterns):
    name_lower = model_name.lower()
    for p in patterns:
        if p in name_lower:
            return True
    return False


@app.route('/api/model-excludes', methods=['GET'])
def list_excludes():
    today = date.today().isoformat()
    with get_db() as conn:
        rows = conn.execute('SELECT * FROM model_excludes ORDER BY pattern').fetchall()
        all_models = conn.execute(
            'SELECT DISTINCT model_name FROM model_prices WHERE fetch_date=?', (today,),
        ).fetchall()
    all_names = [r['model_name'] for r in all_models]
    result = []
    for r in rows:
        r = dict(r)
        p = r['pattern'].lower()
        r['match_count'] = sum(1 for n in all_names if p in n.lower())
        result.append(r)
    return jsonify(result)


@app.route('/api/model-excludes', methods=['POST'])
def add_exclude():
    data = request.json or {}
    pattern = data.get('pattern', '').strip()
    if not pattern:
        return jsonify({'success': False, 'message': '规则不能为空'}), 400
    try:
        with get_db() as conn:
            conn.execute('INSERT INTO model_excludes (pattern) VALUES (?)', (pattern,))
        return jsonify({'success': True, 'message': f'已添加排除规则: {pattern}'})
    except sqlite3.IntegrityError:
        return jsonify({'success': False, 'message': '该规则已存在'}), 400


@app.route('/api/model-excludes/<int:exclude_id>', methods=['DELETE'])
def delete_exclude(exclude_id):
    with get_db() as conn:
        conn.execute('DELETE FROM model_excludes WHERE id=?', (exclude_id,))
    return jsonify({'success': True})


@app.route('/api/dates')
def get_dates():
    with get_db() as conn:
        dates = conn.execute('''
            SELECT DISTINCT fetch_date FROM model_prices
            UNION SELECT DISTINCT fetch_date FROM group_ratios
            ORDER BY fetch_date DESC LIMIT 90
        ''').fetchall()
    return jsonify([d['fetch_date'] for d in dates])


@app.route('/api/trend')
def get_trend():
    model_name = request.args.get('model', '')
    if not model_name:
        return jsonify({'success': False, 'message': 'model parameter required'}), 400

    with get_db() as conn:
        sites = conn.execute(
            'SELECT id, name, is_primary FROM sites ORDER BY is_primary DESC, id',
        ).fetchall()
        rows = conn.execute('''
            SELECT site_id, fetch_date, model_ratio, completion_ratio, model_price, quota_type
            FROM model_prices WHERE model_name=? ORDER BY fetch_date
        ''', (model_name,)).fetchall()

    trend = {}
    for r in rows:
        sid = str(r['site_id'])
        if sid not in trend:
            trend[sid] = []
        trend[sid].append({
            'date': r['fetch_date'],
            'model_ratio': r['model_ratio'],
            'completion_ratio': r['completion_ratio'],
            'model_price': r['model_price'],
            'quota_type': r['quota_type'],
        })

    return jsonify({
        'model': model_name,
        'sites': [dict(s) for s in sites],
        'trend': trend,
    })


@app.route('/api/comparison')
def get_comparison():
    query_date = request.args.get('date', date.today().isoformat())

    with get_db() as conn:
        sites = conn.execute('''
            SELECT s.*,
                (SELECT fetched_at FROM fetch_logs WHERE site_id=s.id AND success=1
                 ORDER BY fetched_at DESC LIMIT 1) as last_success,
                (SELECT success FROM fetch_logs fl WHERE fl.site_id=s.id
                 ORDER BY fetched_at DESC LIMIT 1) as last_status,
                (SELECT error_message FROM fetch_logs fl WHERE fl.site_id=s.id AND success=0
                 ORDER BY fetched_at DESC LIMIT 1) as last_error
            FROM sites s ORDER BY is_primary DESC, id ASC
        ''').fetchall()
        sites = [dict(s) for s in sites]

        models_data = conn.execute(
            'SELECT * FROM model_prices WHERE fetch_date=? ORDER BY model_name',
            (query_date,),
        ).fetchall()

        groups_data = conn.execute(
            'SELECT * FROM group_ratios WHERE fetch_date=? ORDER BY group_name',
            (query_date,),
        ).fetchall()

    # model comparison (apply exclude filters)
    exclude_patterns = get_exclude_patterns()
    model_map = {}
    for m in models_data:
        m = dict(m)
        name = m['model_name']
        if is_model_excluded(name, exclude_patterns):
            continue
        if name not in model_map:
            model_map[name] = {}
        model_map[name][str(m['site_id'])] = {
            'model_ratio': m['model_ratio'],
            'completion_ratio': m['completion_ratio'],
            'cache_ratio': m['cache_ratio'],
            'create_cache_ratio': m['create_cache_ratio'],
            'model_price': m['model_price'],
            'quota_type': m['quota_type'],
            'enable_groups': json.loads(m['enable_groups']) if m['enable_groups'] else [],
            'tags': m['tags'],
            'vendor_name': m['vendor_name'],
        }

    model_comparison = sorted(
        [{'model_name': n, 'prices': p} for n, p in model_map.items()],
        key=lambda x: x['model_name'],
    )

    # group comparison
    group_map = {}
    for g in groups_data:
        g = dict(g)
        name = g['group_name']
        if name not in group_map:
            group_map[name] = {}
        group_map[name][str(g['site_id'])] = g['ratio']

    group_comparison = sorted(
        [{'group_name': n, 'ratios': r} for n, r in group_map.items()],
        key=lambda x: x['group_name'],
    )

    return jsonify({
        'date': query_date,
        'sites': sites,
        'model_comparison': model_comparison,
        'group_comparison': group_comparison,
    })


# ── Scheduler & startup ──────────────────────────────

init_db()

scheduler = BackgroundScheduler(timezone='Asia/Shanghai')
scheduler.add_job(fetch_all_sites, 'cron', hour=FETCH_HOUR, minute=FETCH_MINUTE,
                  id='daily_fetch', replace_existing=True)
scheduler.start()
logger.info("Scheduler: daily fetch at %02d:%02d", FETCH_HOUR, FETCH_MINUTE)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8090, debug=False)
