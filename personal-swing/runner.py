#!/usr/bin/env python3
"""XRAY personal swing START/FINAL V3: resumable IEX EOD scan; no brokerage.

Private, local output only. No raw provider OHLCV is stored in public GitHub.
Checkpoints are hash-scoped to the exact symbol universe and completed session.
"""
import argparse
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import time

import engine

SCHEMA = 'XRAY_PERSONAL_SWING_V3'
CHECKPOINT_SCHEMA = 'XRAY_PERSONAL_V3_CHECKPOINT'


def dump_atomic(path, obj):
    path=Path(path)
    path.parent.mkdir(parents=True,exist_ok=True)
    payload=json.dumps(obj,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)+'\n'
    temp=path.with_suffix(path.suffix+'.tmp')
    temp.write_text(payload,encoding='utf-8')
    os.replace(temp,path)


def sha_symbols(symbols):
    return hashlib.sha256(('\n'.join(symbols)+'\n').encode()).hexdigest()


def analysis_fingerprint():
    """Bind resumable rows to the EXACT code and IEX interpretation that made them.

    Reusing an ASOF+universe checkpoint after an indicator or runner change can
    otherwise silently mix incompatible AL/IZLE/ELE decisions. The fingerprint
    deliberately includes both analysis modules, dependencies, and feed policy.
    """
    digest=hashlib.sha256()
    digest.update(b'XRAY_PERSONAL_IEX_DAILY_RAW_XNAS_ANALYSIS_FINGERPRINT_V1\n')
    for name in ('engine.py','runner.py','requirements.txt'):
        path=Path(__file__).resolve().with_name(name)
        digest.update(name.encode('ascii')+b'\0')
        digest.update(path.read_bytes())
        digest.update(b'\0')
    digest.update(b'feed=iex;timeframe=1Day;adjustment=raw;calendar=XNAS')
    return digest.hexdigest()


def get_scope(symbols=None, repo_watchlist=False, watchlist_file=None, *, asof=None):
    """Exact PIT symbols: INDV→SUPN 3 Nov, ROKU→GNTX forward-only 10 Nov.

    This transforms identifier identity, never price bars or candidate history.
    A future, unreviewed corporate action must fail closed until approved.
    """
    if watchlist_file:
        j=json.loads(Path(watchlist_file).read_text(encoding='utf-8'))
        values=j if isinstance(j,list) else j.get('liquidity_watch_symbols',[])
        if asof is not None:
            if type(asof) is not str or len(asof)!=10:
                raise ValueError('INVALID_PIT_ASOF')
            try:
                if date.fromisoformat(asof).isoformat()!=asof:
                    raise ValueError('INVALID_PIT_ASOF')
            except ValueError as exc:
                raise ValueError('INVALID_PIT_ASOF') from exc
            if type(j) is not dict or type(values) is not list:
                raise ValueError('PIT_WATCHLIST_METADATA_REQUIRED')
            # Exact, owner-reviewed PIT transitions ONLY. The second is a
            # membership replacement, never a historical-price alias:
            # 2026-11-09 still contains ROKU; 2026-11-10 starts GNTX.
            # Neither ROKU nor INDV historical bars are joined to new issuers.
            changes=j.get('point_in_time_symbol_changes',[])
            if type(changes) is not list or len(changes)!=2:
                raise ValueError('UNREVIEWED_PIT_CHANGE_REGISTRY')
            expected=(
                ('2026-11-03','INDV','SUPN',
                 'https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2026-742',
                 'https://www.nasdaqtrader.com/TraderNews.aspx?id=DTN2026-25'),
                ('2026-11-10','ROKU','GNTX',
                 'https://www.nasdaqtrader.com/TraderNews.aspx?id=eca2026-806',
                 'https://www.sec.gov/Archives/edgar/data/355811/000035581126000065/gntx-20260930.htm'),
            )
            for change,approved in zip(changes,expected):
                if type(change) is not dict:
                    raise ValueError('UNREVIEWED_PIT_SYMBOL_CHANGE')
                identity=(change.get('effective_asof_et'),
                          change.get('old_symbol'),change.get('new_symbol'))
                if identity!=approved[:3] or change.get('nasdaq_corporate_action')!=approved[3]:
                    raise ValueError('UNREVIEWED_PIT_SYMBOL_CHANGE')
                if approved[1]=='INDV':
                    if change.get('nasdaq_history_policy')!=approved[4]:
                        raise ValueError('UNREVIEWED_PIT_SYMBOL_CHANGE')
                else:
                    if (change.get('replacement_issuer_sec')!=approved[4] or
                        change.get('sec_confirmation')!=
                          'https://www.sec.gov/Archives/edgar/data/1428439/000119312526451874/d181620d8k.htm' or
                        change.get('history_policy')!=
                          'NO_ROKU_GNTX_PRICE_HISTORY_JOIN_HISTORICAL_EPISODES_UNCHANGED' or
                        change.get('status')!=
                          'OWNER_APPROVED_2026_11_10_FORWARD_ONLY_NO_BACKFILL_NO_REPLAY'):
                        raise ValueError('UNREVIEWED_PIT_SYMBOL_CHANGE')
                if asof>=approved[0]:
                    old_name,new_name=approved[1:3]
                    if values.count(old_name)!=1 or new_name in values:
                        raise ValueError('PIT_SYMBOL_IDENTITY_COLLISION')
                    values=[new_name if s==old_name else s for s in values]
    elif symbols:
        values=[s.strip() for s in symbols.split(',')]
    elif repo_watchlist:
        values=engine.read_watchlist(repo=True)
    else:
        values=engine.DEFAULT_SYMBOLS
    # Refuse silently converting case, duplicate securities or malformed identities.
    if (not isinstance(values,list) or not values or any(not isinstance(s,str) or not s or
          s!=s.upper() or not s.isascii() or any(c not in 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.' for c in s)
          for s in values) or len(values)!=len(set(values))):
        raise ValueError('INVALID_EXACT_CASE_SENSITIVE_SYMBOL_SCOPE')
    return values


def _unique_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('CHECKPOINT_DUPLICATE_JSON_KEY')
        result[key] = value
    return result


def _validate_bound_rows(rows, symbols, asof):
    """Structural identity only; not provider provenance or content authenticity."""
    if not isinstance(rows, dict) or not set(rows).issubset(set(symbols)):
        raise ValueError('CHECKPOINT_SCOPE_CORRUPTION')
    for symbol, row in rows.items():
        if (not isinstance(row, dict) or row.get('symbol') != symbol
                or row.get('asof_et') != asof
                or row.get('decision') not in ('AL', 'IZLE', 'ELE', 'VERI_YETERSIZ')):
            raise ValueError('CHECKPOINT_ROW_IDENTITY_HOLD')


def fresh_checkpoint(path, asof, symbols):
    h=sha_symbols(symbols)
    fingerprint=analysis_fingerprint()
    p=Path(path)
    if p.exists():
        data=json.loads(p.read_text(encoding='utf-8'), object_pairs_hook=_unique_json_object)
        if data.get('schema')!=CHECKPOINT_SCHEMA:raise ValueError('INVALID_CHECKPOINT_SCHEMA')
        if (data.get('asof_et')==asof and data.get('scope_sha256')==h
                and data.get('scope_count')==len(symbols)
                and data.get('analysis_fingerprint_sha256')==fingerprint):
            rows=data.get('rows')
            _validate_bound_rows(rows,symbols,asof)
            return data
        # Do not overwrite the prior day's checkpoint without preserving it.
        old_version=str(data.get('analysis_fingerprint_sha256') or 'legacy')[:10]
        stem=f'{p.stem}_{data.get("asof_et","unknown")}_{data.get("scope_sha256","")[:10]}_{old_version}'
        # Keep EVERY prior checkpoint; never clobber another policy revision.
        archive=p.with_name(stem+'.json')
        index=0
        while archive.exists():
            index+=1
            archive=p.with_name(f'{stem}_{index}.json')
        p.replace(archive)
    return {'schema':CHECKPOINT_SCHEMA,'asof_et':asof,'scope_sha256':h,
            'analysis_fingerprint_sha256':fingerprint,
            'scope_count':len(symbols),'symbols':symbols,'rows':{},'error_groups':[],
            'finished':False}


def scan(asof, symbols, output_dir, *, batch_size=10, max_batches=None,
         read_batch=None, pause=0):
    """Persist successful groups, resume only remaining. Provider failures never turn into ELE.

    read_batch(group,asof) returns {symbol:[bars]}. For testing this can be injected.
    """
    if not 1<=batch_size<=10:raise ValueError('BATCH_SIZE_1_TO_10')
    output_dir=Path(output_dir)
    checkpoint_path=output_dir/'checkpoint.json'
    cp=fresh_checkpoint(checkpoint_path,asof,symbols)
    if cp['symbols']!=symbols:raise ValueError('CHECKPOINT_SYMBOL_ORDER_DRIFT')
    finished=cp['rows']; errors=[]; attempted=0
    if read_batch is None:read_batch=lambda group,day:engine.live_read(group,day)
    for pos in range(0,len(symbols),batch_size):
        group=symbols[pos:pos+batch_size]
        if all(s in finished and finished[s].get('decision')!='VERI_YETERSIZ' for s in group):continue
        if max_batches is not None and attempted>=max_batches:break
        attempted+=1
        try:
            # Do not mix new provider returns with successful older checkpoint rows.
            missing=[s for s in group if s not in finished or finished[s].get('decision')=='VERI_YETERSIZ']
            bars=read_batch(missing,asof)
            if not isinstance(bars,dict):raise ValueError('NONDICT_VENDOR_RESPONSE')
            new={}
            for s in missing:
                if s not in bars:
                    new[s]={'symbol':s,'asof_et':asof,'decision':'VERI_YETERSIZ',
                            'reasons':['MISSING_PROVIDER_SYMBOL']}
                else:
                    try:new[s]=engine.analyze(s,bars[s],asof)
                    except (ValueError,KeyError,TypeError,ZeroDivisionError) as ex:
                        new[s]={'symbol':s,'asof_et':asof,'decision':'VERI_YETERSIZ',
                                'reasons':[f'INVALID_SYMBOL_DATA:{type(ex).__name__}']}
            _validate_bound_rows(new,missing,asof)
            finished.update(new)
            cp['rows']=finished
            cp['error_groups']=errors
            dump_atomic(checkpoint_path,cp)
        except Exception as ex:
            # Missing network access is not evidence for ELE, AL, or zero candidates.
            errors.append({'symbols':group,'kind':type(ex).__name__,'message':str(ex)[:180]})
            cp['error_groups']=errors
            dump_atomic(checkpoint_path,cp)
            # Quota or non-retryable auth failure: stop the run and retain cursor.
            if isinstance(ex,(PermissionError,RuntimeError)) or '401' in str(ex) or '403' in str(ex) or '429' in str(ex):
                break
        if pause:time.sleep(pause)
    _validate_bound_rows(finished,symbols,asof)
    cp['finished']=len(finished)==len(symbols)
    cp['updated_at_utc']=datetime.now(timezone.utc).isoformat()
    cp['error_groups']=errors
    dump_atomic(checkpoint_path,cp)
    rows=[finished[s] for s in symbols if s in finished]
    snap=engine.assemble(rows,asof,f'personal IEX, processed {len(rows)}/{len(symbols)}')
    valid_rows=sum(r.get('decision') in ('AL','IZLE','ELE') for r in rows)
    missing_rows=len(rows)-valid_rows
    snap.update({'valid_data_symbols':valid_rows,'insufficient_data_symbols':missing_rows,
                 'valid_data_coverage_complete':cp['finished'] and missing_rows==0,
                 'schema':SCHEMA,'requested_symbols':len(symbols),
                 'processed_symbols':len(rows),'remaining_symbols':len(symbols)-len(rows),
                 'scope_sha256':cp['scope_sha256'],
                 'analysis_fingerprint_sha256':cp['analysis_fingerprint_sha256'],
                 'coverage_complete':cp['finished'],
                 'partial_scan':not cp['finished'],
                 'failed_groups':errors,
                 'new_signal_publishable':cp['finished'] and missing_rows==0,
                 'publisher':'PRIVATE_LOCAL_ONLY_NO_BROKER'})
    # Publish only an all-valid full-universe result. Partial progress is an
    # independent diagnostic file and must never replace the latest FINAL.
    if snap['valid_data_coverage_complete']:
        dump_atomic(output_dir/'latest.json',snap)
    else:
        dump_atomic(output_dir/'progress.json',snap)
    if snap['valid_data_coverage_complete']:
        dump_atomic(output_dir/'snapshots'/f'{asof}.json',snap)
    return snap


def main(argv=None):
    p=argparse.ArgumentParser()
    p.add_argument('--watchlist-file',help='Local JSON with liquidity_watch_symbols')
    p.add_argument('--repo-watchlist',action='store_true')
    p.add_argument('--symbols')
    p.add_argument('--asof')
    p.add_argument('--dir',default='private-data')
    p.add_argument('--batch-size',type=int,default=10)
    p.add_argument('--max-batches',type=int)
    p.add_argument('--pause',type=float,default=0)
    a=p.parse_args(argv)
    asof=a.asof or engine.trading_asof().isoformat()
    engine.validate_asof(asof)
    syms=get_scope(a.symbols,a.repo_watchlist,a.watchlist_file,asof=asof)
    result=scan(asof,syms,a.dir,batch_size=a.batch_size,max_batches=a.max_batches,pause=a.pause)
    print(json.dumps({'asof_et':asof,'requested':len(syms),
          'processed':result['processed_symbols'],'complete':result['coverage_complete'],
          'decisions':result['counts']},ensure_ascii=False))
    return 0 if result['valid_data_coverage_complete'] else 2


if __name__=='__main__':sys.exit(main())
