#!/usr/bin/env python3
"""Sends an ntfy push for every drone that shows up.

A "new drone" is a real Remote ID serial number (test modules excluded) heard
by the detector after at least 30 minutes of silence from that serial: one
alert per flight, not per frame. Runs every few minutes from GitHub Actions.

State lives in the ntfy topic itself: before sending, the script reads the
topic's recent messages and skips arrivals it already announced. If that read
fails, it sends nothing (a duplicate is worse than a five-minute delay); a
send that fails is retried on the next run.

Environment: CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, NTFY_TOPIC,
NTFY_SERVER (default https://ntfy.sh). Pass --dry-run to print instead of send,
and --hours N to look further back.
"""
import json, os, re, sys, urllib.parse, urllib.request
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

NY = ZoneInfo('America/New_York')
QUIET_MIN = 30          # silence that makes the next frame a new arrival
SERIAL_RE = re.compile(r'Serial ([0-9A-Z]{6,20})$', re.M)
MAKES = {'1581': 'DJI', '1668': 'Skydio'}

def env(name, default=None):
    v = os.environ.get(name, default)
    if v is None: sys.exit(f'missing {name}')
    return v

def clickhouse(sql):
    q = urllib.parse.urlencode({'user': env('CLICKHOUSE_USER', 'uav_app'), 'password': env('CLICKHOUSE_PASSWORD')})
    req = urllib.request.Request(f"{env('CLICKHOUSE_URL').rstrip('/')}/?{q}", data=sql.encode())
    with urllib.request.urlopen(req, timeout=90) as r:   # the service may be waking up
        return [json.loads(l) for l in r.read().decode().splitlines() if l.strip()]

def arrivals(hours):
    """First frame of each drone after QUIET_MIN of silence, within the last `hours`."""
    look = hours * 60 + QUIET_MIN + 30
    return clickhouse(f"""
WITH
  frames AS (
    SELECT captured_at AS t, lower(hex(transmitter_mac)) AS mac, rssi_dbm AS rssi,
           ifNull(channel, 0) AS ch, toString(transport) AS tr,
           if(bitShiftRight(reinterpretAsUInt8(substring(payload, 1, 1)), 4) = 15,
              arrayMap(i -> substring(payload, 4 + 25 * i, 25),
                       range(least(reinterpretAsUInt8(substring(payload, 3, 1)), intDiv(length(payload) - 3, 25)))),
              if(length(payload) = 25, [payload], [])) AS msgs,
           arrayFirst(m -> bitShiftRight(reinterpretAsUInt8(substring(m, 1, 1)), 4) = 0
                       AND bitShiftRight(reinterpretAsUInt8(substring(m, 2, 1)), 4) = 1, msgs) AS id_msg,
           arrayFirst(m -> bitShiftRight(reinterpretAsUInt8(substring(m, 1, 1)), 4) = 1, msgs) AS loc,
           replaceRegexpOne(substring(id_msg, 3, 20), '\\\\x00.*$', '') AS serial,
           if(loc = '', 0, reinterpretAsInt32(substring(loc, 6, 4)) / 1e7) AS lat,
           if(loc = '', 0, reinterpretAsInt32(substring(loc, 10, 4)) / 1e7) AS lon
    FROM default.packets2
    WHERE captured_at >= now() - INTERVAL {look} MINUTE AND source_id NOT LIKE 'BENCH-%'),
  real AS (
    SELECT * FROM frames
    WHERE match(serial, '^[0-9A-Z]{{6,20}}$') AND NOT startsWith(serial, 'BENCH') AND NOT startsWith(serial, 'TEST')),
  marked AS (
    SELECT *, lagInFrame(t, 1, toDateTime64('1970-01-01 00:00:00', 6, 'UTC'))
              OVER (PARTITION BY serial ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev
    FROM real),
  faa AS (
    SELECT serial, argMax(make, looked_up_at) AS make, argMax(model, looked_up_at) AS model
    FROM default.uav_faa GROUP BY serial)
SELECT m.serial AS serial, toUnixTimestamp64Milli(m.t) / 1000 AS ts, m.mac AS mac, m.rssi AS rssi, m.ch AS ch,
       m.tr AS tr, m.lat AS lat, m.lon AS lon, f.make AS make, f.model AS model
FROM marked AS m LEFT JOIN faa AS f ON f.serial = m.serial
WHERE dateDiff('second', m.prev, m.t) > {QUIET_MIN * 60} AND m.t >= now() - INTERVAL {hours * 60} MINUTE
ORDER BY m.t
FORMAT JSONEachRow""")

def ntfy(path, data=None):
    req = urllib.request.Request(env('NTFY_SERVER', 'https://ntfy.sh').rstrip('/') + path, data=data,
                                 headers={'Content-Type': 'application/json'} if data else {})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read().decode()

def already_sent(hours):
    """{serial: [send times]} for alerts already in the topic."""
    sent = {}
    body = ntfy(f"/{env('NTFY_TOPIC')}/json?poll=1&since={hours + 2}h")
    for line in body.splitlines():
        m = json.loads(line)
        if m.get('event') != 'message': continue
        for s in SERIAL_RE.findall(m.get('message', '')):
            sent.setdefault(s, []).append(m['time'])
    return sent

def name(a):
    make = a.get('make') or MAKES.get(a['serial'][:4], '')
    model = a.get('model') or ''
    if make and model.lower().startswith(make.lower()): return model
    return ' '.join(x for x in (make, model) if x) or 'Unknown drone'

def message(a):
    when = datetime.fromtimestamp(a['ts'], NY).strftime('%-I:%M %p')
    band = 'Bluetooth' if a['tr'] == 'ble' else ('5 GHz' if a['ch'] > 14 else '2.4 GHz') + f", ch {a['ch']}"
    body = f"First heard {when} on {band}, {a['rssi']} dBm.\nSerial {a['serial']}"
    out = {'topic': env('NTFY_TOPIC'), 'title': f'New drone: {name(a)}', 'message': body, 'tags': ['helicopter']}
    if a['lat'] and a['lon']:
        out['click'] = f"https://www.google.com/maps?q={a['lat']:.6f},{a['lon']:.6f}"
    return out

def main():
    missing = [n for n in ('NTFY_TOPIC', 'CLICKHOUSE_PASSWORD') if not os.environ.get(n)]
    if missing and '--dry-run' not in sys.argv:
        print(f"::warning::Secret(s) {', '.join(missing)} not set; no alerts sent. Add them under Settings > Secrets and variables > Actions.")
        return
    dry = '--dry-run' in sys.argv
    hours = int(sys.argv[sys.argv.index('--hours') + 1]) if '--hours' in sys.argv else 2
    found = arrivals(hours)
    sent = {} if dry else already_sent(hours)          # raises (and sends nothing) if ntfy can't be read
    failures = 0
    for a in found:
        if any(t >= a['ts'] - 5 for t in sent.get(a['serial'], [])):
            continue
        msg = message(a)
        if dry:
            print(json.dumps(msg)); continue
        try:
            ntfy('/', json.dumps(msg).encode()); print('sent', msg['title'], a['serial'])
        except Exception as e:                           # retried on the next run
            failures += 1; print('send failed', a['serial'], e, file=sys.stderr)
    print(f'{len(found)} arrivals in the last {hours} h')
    sys.exit(1 if failures else 0)

if __name__ == '__main__':
    main()
