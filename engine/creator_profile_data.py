"""Merge evidenced public profile observations without changing video queues."""
import csv
import json
import os
import re
import time
import uuid
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse
from atomic_files import atomic_replace

DISPLAY_FIELDS = (
    'following_display', 'followers_display', 'total_likes_display',
    'official_douyin_id_display', 'ip_location_display', 'gender_display',
    'bio_display', 'verification_display',
)


def exact_integer(display):
    if isinstance(display, str) and re.fullmatch(r'\d[\d,]*', display.strip()):
        return int(display.replace(',', '').strip())
    return None


def read_observation(path):
    # Windows may briefly deny a reader while an atomic observation is replaced.
    for attempt in range(7):
        try:
            return json.loads(path.read_text(encoding='utf-8'))
        except (PermissionError, json.JSONDecodeError):
            if attempt == 6:
                raise
            time.sleep(min(0.05 * 2 ** attempt, 0.8))


def validate_profile_observation(observation, *, expected_id=None, roster=None):
    handle = observation.get('douyin_id') if isinstance(observation, dict) else None
    if not isinstance(handle, str) or not handle or (expected_id and handle != expected_id):
        raise ValueError('Profile observation ID does not match its source file')
    if roster is not None and handle not in roster:
        raise ValueError('Profile is outside the source roster')
    if observation.get('collection_method') == 'official_guest_profile_api':
        from guest_profile_evidence import validate_api_observation
        return validate_api_observation(observation)
    source = observation.get('profile_url')
    parsed = urlparse(source or '')
    if parsed.hostname != 'www.douyin.com' or not parsed.path.startswith('/user/'):
        raise ValueError('Profile evidence must have an official profile URL')
    values = observation.get('fields')
    statuses = observation.get('field_status')
    raw = observation.get('raw_header_text')
    if not isinstance(values, dict) or not isinstance(statuses, dict) or not raw or not observation.get('identity_verified'):
        raise ValueError('Profile identity and visible header evidence are required')
    visual = observation.get('gender_visual_evidence') or {}
    for field in DISPLAY_FIELDS:
        value = values.get(field)
        if value is not None and not isinstance(value, str):
            raise ValueError('Profile display values must preserve their visible text: ' + field)
        visual_gender = (field == 'gender_display' and visual.get('source') == 'official_profile_screenshot'
                         and (visual.get('symbol'), visual.get('value')) in (('♂', '男'), ('♀', '女'))
                         and visual.get('value') == value)
        if value and value not in raw and not visual_gender:
            raise ValueError('Profile value lacks visible header evidence: ' + field)
        if statuses.get(field) not in ('observed', 'not_displayed'):
            raise ValueError('Missing field observation status: ' + field)
    tags = observation.get('other_tags', [])
    if not isinstance(tags, list) or any(not isinstance(tag, str) or tag not in raw for tag in tags):
        raise ValueError('Profile tags lack visible header evidence')
    if not observation.get('observed_at'):
        raise ValueError('Profile observation timestamp is required')
    return observation


def read_profile_observations(work, roster=None):
    allowed = set(roster) if roster is not None else None
    observations = {}
    for path in sorted((Path(work) / 'creator_profile_observations').glob('*.json')):
        observation = read_observation(path)
        validate_profile_observation(observation, expected_id=path.stem, roster=allowed)
        observations[observation['douyin_id']] = observation
    return observations


def observation_is_at_least_as_new(existing, incoming):
    """Keep an existing valid observation when it is no older than an import row."""
    try:
        old_stamp = datetime.fromisoformat(existing['observed_at'].replace('Z', '+00:00')).timestamp()
        new_stamp = datetime.fromisoformat(incoming['observed_at'].replace('Z', '+00:00')).timestamp()
        return old_stamp >= new_stamp
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def profile_records(db, work):
    db.execute('''CREATE TABLE IF NOT EXISTS creator_profile_details (
        douyin_id TEXT PRIMARY KEY, profile_url TEXT, nickname_display TEXT,
        following_display TEXT, following_count_exact INTEGER,
        followers_display TEXT, followers_count_exact INTEGER,
        total_likes_display TEXT, total_likes_count_exact INTEGER,
        official_douyin_id_display TEXT, ip_location_display TEXT,
        gender_display TEXT, bio_display TEXT, verification_display TEXT,
        other_tags_json TEXT, field_status_json TEXT, raw_header_text TEXT,
        observed_at TEXT, collection_status TEXT)''')
    if 'gender_evidence_json' not in {row[1] for row in db.execute('PRAGMA table_info(creator_profile_details)')}:
        db.execute('ALTER TABLE creator_profile_details ADD COLUMN gender_evidence_json TEXT')
    roster = {row[0] for row in db.execute('SELECT douyin_id FROM creators')}
    observations = read_profile_observations(work, roster)
    for observation in observations.values():
        handle = observation['douyin_id']
        source = observation['profile_url']
        values = observation['fields']
        statuses = observation['field_status']
        raw = observation['raw_header_text']
        tags = observation.get('other_tags', [])
        db.execute('''INSERT OR REPLACE INTO creator_profile_details
            (douyin_id,profile_url,nickname_display,following_display,following_count_exact,
             followers_display,followers_count_exact,total_likes_display,total_likes_count_exact,
             official_douyin_id_display,ip_location_display,gender_display,bio_display,
             verification_display,other_tags_json,field_status_json,raw_header_text,
             observed_at,collection_status,gender_evidence_json)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''', (
            handle, source, values.get('nickname_display'),
            values.get('following_display'), exact_integer(values.get('following_display')),
            values.get('followers_display'), exact_integer(values.get('followers_display')),
            values.get('total_likes_display'), exact_integer(values.get('total_likes_display')),
            values.get('official_douyin_id_display'), values.get('ip_location_display'),
            values.get('gender_display'), values.get('bio_display'),
            values.get('verification_display'), json.dumps(tags, ensure_ascii=False),
            json.dumps(statuses, ensure_ascii=False), raw, observation['observed_at'],
            'collected_public_page', json.dumps(observation.get('gender_visual_evidence'), ensure_ascii=False)))
    saved = {row['douyin_id']: dict(row) for row in db.execute('SELECT * FROM creator_profile_details')}
    directory = {row['douyin_id']: dict(row) for row in db.execute('SELECT * FROM profile_snapshots')}
    output = []
    for row in db.execute('SELECT douyin_id,min(source_rank) AS first_source_rank FROM creators GROUP BY douyin_id ORDER BY first_source_rank'):
        handle = row['douyin_id']
        first = db.execute('SELECT * FROM creators WHERE source_rank=?', (row['first_source_rank'],)).fetchone()
        current = saved.get(handle)
        record = dict(current) if current else {field: None for field in DISPLAY_FIELDS}
        evidence = observations.get(handle, {})
        record.update(collection_method=evidence.get('collection_method','visible_profile_dom' if current else None),
                      profile_login_used=evidence.get('login_used'),
                      profile_source_endpoint=evidence.get('source_endpoint'),
                      profile_raw_response_path=evidence.get('raw_response_path'),
                      profile_extra_public_json=json.dumps(evidence.get('api_user_public',{}),ensure_ascii=False))
        record.update(douyin_id=handle, first_source_rank=first['source_rank'], source_nickname=first['nickname'])
        record['profile_url'] = record.get('profile_url') or directory.get(handle, {}).get('profile_url')
        if not current:
            record.update(collection_status='pending_profile_details', observed_at=None,
                          other_tags_json='[]', raw_header_text=None,
                          field_status_json=json.dumps({field: 'pending' for field in DISPLAY_FIELDS}))
        output.append(record)
    return output


def export_profile_csv(path, records, creators):
    records = {row['douyin_id']: row for row in records}
    headers = ['原序号', '原名单博主名称', '原名单抖音号', '主页博主名称', '主页抖音号',
               '关注数（页面原文）', '粉丝数（页面原文）', '获赞数（页面原文）',
               'IP属地', '性别（公开标注）', '其他公开标签', '简介', '认证标注',
               '资料状态', '未显示字段', '采集时间（北京时间）', '官网主页', '主页资料原文']
    temp = path.with_name(f'{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp')
    with temp.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(headers)
        for creator in creators:
            record = records[creator['douyin_id']]
            statuses = json.loads(record['field_status_json'])
            stamp = record.get('observed_at')
            if stamp:
                from datetime import datetime, timedelta, timezone
                stamp = datetime.fromisoformat(stamp.replace('Z', '+00:00')).astimezone(timezone(timedelta(hours=8))).isoformat(timespec='seconds')
            values = [creator['source_rank'], creator['nickname'], creator['douyin_id'],
                      record.get('nickname_display'), record.get('official_douyin_id_display'),
                      record.get('following_display'), record.get('followers_display'), record.get('total_likes_display'),
                      record.get('ip_location_display'), record.get('gender_display'),
                      '；'.join(json.loads(record['other_tags_json'])), record.get('bio_display'),
                      record.get('verification_display'),
                      '已采集公开主页' if record['collection_status'] == 'collected_public_page' else '待采集主页资料',
                      '；'.join({'following_display':'关注数','followers_display':'粉丝数','total_likes_display':'获赞数',
                                'official_douyin_id_display':'主页抖音号','ip_location_display':'IP属地',
                                'gender_display':'性别','bio_display':'简介','verification_display':'认证标注'}.get(field,field)
                               for field, status in statuses.items() if status == 'not_displayed'),
                      stamp, record.get('profile_url'), record.get('raw_header_text')]
            values = [("'" + value) if isinstance(value, str) and
                      (value.startswith(('=', '+', '-', '@')) or (value.isdigit() and len(value) > 15)) else value
                      for value in values]
            writer.writerow(values)
    atomic_replace(temp, path)
