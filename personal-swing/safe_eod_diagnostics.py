"""Pure diagnostic adapter for the pinned V185 EOD snapshot. No I/O or retries.
No symbol names, exception message, URL, credentials, prices or signals returned.
"""
from collections import Counter
import re

KINDS={'PermissionError':'AUTH_OR_PERMISSION','RuntimeError':'RUNTIME_ERROR','TimeoutError':'TIMEOUT','ConnectionError':'CONNECTION_ERROR','HTTPError':'HTTP_ERROR','URLError':'URL_ERROR','ValueError':'INVALID_RESPONSE','KeyError':'INVALID_RESPONSE','TypeError':'INVALID_RESPONSE','JSONDecodeError':'INVALID_RESPONSE'}
MARKERS={k:k for k in ('ALPACA_INVALID_RESPONSE_SCHEMA','ALPACA_UNREQUESTED_SYMBOL','ALPACA_REPEATED_OR_INVALID_PAGE_TOKEN','ALPACA_PAGINATION_OVER_50_PAGES','MISSING_PERSONAL_DATA_ONLY_API_KEYS','NONDICT_VENDOR_RESPONSE')}

def classify(kind,message):
    if not isinstance(kind,str) or not isinstance(message,str): return 'UNKNOWN'
    # Match exact conventional HTTPError text, not digits embedded in a URL/token.
    m=re.match(r'^HTTP Error (401|403|429|500|502|503|504):',message)
    if kind=='HTTPError' and m: return 'HTTP_'+m.group(1)
    if message in MARKERS: return MARKERS[message]
    if re.fullmatch(r'ALPACA_(?:BAR_NOT_DICT|MISSING_[a-z]+|INVALID_[A-Za-z_]+|BARS_NOT_LIST|BAD_RANGE)_[A-Z0-9.]+',message): return 'ALPACA_BAR_CONTRACT'
    return KINDS.get(kind,'OTHER')

# Fixed enum only. Never return symbol, raw payload, or exception text.
_BAR_FIELDS = ('timestamp', 'open', 'high', 'low', 'close', 'volume')
_BAR_PREFIXES = {
    'ALPACA_BAR_NOT_DICT_': 'BAR_NOT_DICT',
    'ALPACA_BARS_NOT_LIST_': 'BARS_NOT_LIST',
    'ALPACA_INVALID_TIMESTAMP_': 'INVALID_TIMESTAMP',
    'ALPACA_TIMESTAMP_WITHOUT_TZ_': 'TIMESTAMP_WITHOUT_TZ',
    'ALPACA_BAD_RANGE_': 'BAD_RANGE',
    **{'ALPACA_MISSING_'+f+'_': 'MISSING_'+f.upper() for f in _BAR_FIELDS},
    **{'ALPACA_INVALID_'+f+'_': 'INVALID_'+f.upper() for f in _BAR_FIELDS[1:]},
}

def bar_contract_subreason(kind, message, group):
    if kind != 'ValueError' or type(message) is not str:
        return None
    # Exact equality to an expected member, never a substring or fuzzy match.
    for prefix, code in _BAR_PREFIXES.items():
        if any(message == prefix+s for s in group):
            return code
    return None

def diagnose(snapshot,symbols,batch_size,max_batches):
    if type(symbols) is not list or not symbols or any(type(s) is not str for s in symbols) or len(set(symbols))!=len(symbols) or type(batch_size) is not int or not 1<=batch_size<=10: return {'status':'DIAGNOSTIC_HOLD'}
    if not isinstance(snapshot,dict): return {'status':'DIAGNOSTIC_HOLD'}
    rows=snapshot.get('rows'); errors=snapshot.get('failed_groups'); universe=len(symbols)
    if not isinstance(rows,list) or not isinstance(errors,list): return {'status':'DIAGNOSTIC_HOLD'}
    position={s:i for i,s in enumerate(symbols)}
    actual={}; missing=Counter(); histogram=Counter(); bar_subreasons=Counter(); failures=[]; malformed=0
    for row in rows:
        if not isinstance(row,dict) or type(row.get('symbol')) is not str or row['symbol'] not in position or row['symbol'] in actual: return {'status':'DIAGNOSTIC_HOLD'}
        if row.get('decision') not in ('AL','IZLE','ELE','VERI_YETERSIZ'): return {'status':'DIAGNOSTIC_HOLD'}
        actual[row['symbol']]=row['decision']
    for i,s in enumerate(symbols):
        if s not in actual: missing[i//batch_size]+=1
    for e in errors:
        if not isinstance(e,dict) or not isinstance(e.get('symbols'),list) or not e['symbols'] or any(type(s) is not str or s not in position for s in e['symbols']): malformed+=1; continue
        group=position[e['symbols'][0]]//batch_size
        if e['symbols']!=symbols[group*batch_size:(group+1)*batch_size]: malformed+=1; continue
        code=classify(e.get('kind'),e.get('message'))
        histogram[code]+=1; failures.append({'group_index_zero_based':group,'code':code,'group_size':len(e['symbols'])})
        subreason=bar_contract_subreason(e.get('kind'),e.get('message'),e['symbols'])
        if subreason is not None: bar_subreasons[subreason]+=1
        elif code == 'ALPACA_BAR_CONTRACT': bar_subreasons['UNCLASSIFIED_BAR_CONTRACT']+=1
    invalid=sum(v=='VERI_YETERSIZ' for v in actual.values())
    counts=(len(actual),universe-len(actual),invalid,len(actual)-invalid)
    expected=tuple(snapshot.get(k) for k in ('processed_symbols','remaining_symbols','insufficient_data_symbols','valid_data_symbols'))
    if any(type(v) is not int for v in expected) or counts!=expected or snapshot.get('valid_data_coverage_complete') is not (counts[1]==0 and invalid==0): return {'status':'DIAGNOSTIC_HOLD'}
    return {'status':'DIAGNOSTIC_PARTIAL' if malformed else 'DIAGNOSTIC_OK','groups_expected':(universe+batch_size-1)//batch_size,'unprocessed_by_group':[{'group_index_zero_based':g,'count':n} for g,n in sorted(missing.items())],'failure_codes':dict(sorted(histogram.items())),'bar_contract_subreasons':dict(sorted(bar_subreasons.items())),'failed_groups':failures,'malformed_failure_records':malformed,'max_batches_configured':max_batches if type(max_batches) is int and max_batches>=0 else None,'actual_provider_calls':None,'retry_authorized':False,'production_eligible':False}
