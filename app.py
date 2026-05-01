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
        ''')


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


def fetch_site_pricing(site_id, url):
    today = date.today().isoformat()
    pricing_url = f"{url}/api/pricing"

    try:
        resp = http_requests.get(pricing_url, timeout=REQUEST_TIMEOUT, headers={
            'User-Agent': 'PricingMonitor/1.0',
        })
        resp.raise_for_status()
        data = resp.json()

        if not data.get('success'):
            raise Exception(data.get('message', '接口返回 success=false'))

        vendors = {v['id']: v.get('name', '') for v in data.get('vendors', [])}

        with get_db() as conn:
            conn.execute('DELETE FROM model_prices WHERE site_id=? AND fetch_date=?', (site_id, today))
            conn.execute('DELETE FROM group_ratios WHERE site_id=? AND fetch_date=?', (site_id, today))

            models = data.get('data', [])
            for m in models:
                conn.execute('''
                    INSERT INTO model_prices
                    (site_id,fetch_date,model_name,model_ratio,completion_ratio,
                     cache_ratio,create_cache_ratio,model_price,quota_type,
                     enable_groups,tags,vendor_name)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                ''', (
                    site_id, today, m['model_name'],
                    m.get('model_ratio', 0),
                    m.get('completion_ratio', 0),
                    m.get('cache_ratio', 0),
                    m.get('create_cache_ratio', 0),
                    m.get('model_price', 0),
                    m.get('quota_type', 0),
                    json.dumps(m.get('enable_groups', []), ensure_ascii=False),
                    m.get('tags', ''),
                    vendors.get(m.get('vendor_id'), ''),
                ))

            group_ratio = data.get('group_ratio', {})
            for gname, ratio in group_ratio.items():
                conn.execute(
                    'INSERT INTO group_ratios (site_id,fetch_date,group_name,ratio) VALUES (?,?,?,?)',
                    (site_id, today, gname, ratio),
                )

            conn.execute(
                'INSERT INTO fetch_logs (site_id,success,model_count,group_count) VALUES (?,1,?,?)',
                (site_id, len(models), len(group_ratio)),
            )

        logger.info("Fetched site %s (%s): %d models, %d groups", site_id, url, len(models), len(group_ratio))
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


def fetch_all_sites():
    logger.info("Starting fetch for all sites")
    with get_db() as conn:
        sites = conn.execute('SELECT id, url FROM sites').fetchall()
    results = []
    for site in sites:
        success, error = fetch_site_pricing(site['id'], site['url'])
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
    return jsonify([dict(s) for s in sites])


@app.route('/api/sites', methods=['POST'])
def add_site():
    data = request.json or {}
    name = data.get('name', '').strip()
    url = normalize_url(data.get('url', ''))
    is_primary = 1 if data.get('is_primary') else 0

    if not url:
        return jsonify({'success': False, 'message': 'URL不能为空'}), 400

    if not name:
        name = detect_site_name(url)

    try:
        with get_db() as conn:
            if is_primary:
                conn.execute('UPDATE sites SET is_primary=0')
            conn.execute('INSERT INTO sites (name,url,is_primary) VALUES (?,?,?)', (name, url, is_primary))
            site_id = conn.execute('SELECT last_insert_rowid()').fetchone()[0]

        success, error = fetch_site_pricing(site_id, url)
        msg = '站点已添加' + ('，数据获取成功' if success else f'，但数据获取失败: {error}')
        return jsonify({'success': True, 'message': msg, 'fetch_success': success})
    except sqlite3.IntegrityError:
        return jsonify({'success': False, 'message': '该URL已存在'}), 400


@app.route('/api/sites/<int:site_id>', methods=['DELETE'])
def delete_site(site_id):
    with get_db() as conn:
        conn.execute('DELETE FROM sites WHERE id=?', (site_id,))
    return jsonify({'success': True})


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
        site = conn.execute('SELECT url FROM sites WHERE id=?', (site_id,)).fetchone()
    if not site:
        return jsonify({'success': False, 'message': '站点不存在'}), 404
    success, error = fetch_site_pricing(site_id, site['url'])
    return jsonify({'success': success, 'error': error})


@app.route('/api/dates')
def get_dates():
    with get_db() as conn:
        dates = conn.execute('''
            SELECT DISTINCT fetch_date FROM model_prices
            UNION SELECT DISTINCT fetch_date FROM group_ratios
            ORDER BY fetch_date DESC LIMIT 30
        ''').fetchall()
    return jsonify([d['fetch_date'] for d in dates])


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

    # model comparison
    model_map = {}
    for m in models_data:
        m = dict(m)
        name = m['model_name']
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
