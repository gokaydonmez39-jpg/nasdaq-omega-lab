"""Offline shared-authority experiment; never grants production permission.
Only a disposable, local bare Git repository, no network or remote transport.
The protected-production-ref assumption is deliberately NOT asserted here.
"""
import json
import os
from pathlib import Path
import subprocess
import tempfile
from datetime import datetime
from contextlib import contextmanager
import re

import local_epoch_recovery as lr
import schedule_failover as sf
import fallback_source_provenance as fp

class Hold(RuntimeError): pass

def need(ok, code):
    if not ok: raise Hold(code)

def canon(x):
    return json.dumps(x, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode('ascii')

class SharedLocalEpoch:
    """Create-only refs, shared by separate clients; synthetic evidence only."""
    def __init__(self, root, approved_sha):
        self.root=Path(root).resolve()
        need((self.root/'OMEGA_OFFLINE_LAB').is_file(), 'NOT_OFFLINE_LAB')
        need(isinstance(approved_sha,str) and re.fullmatch('[0-9a-f]{40}',approved_sha) is not None,'SOURCE_PIN_INVALID')
        self.pin=approved_sha
        need((self.root/'OMEGA_OFFLINE_LAB').read_text()==approved_sha,'LAB_PIN_MISMATCH')
    @classmethod
    @contextmanager
    def scratch(cls, approved_sha):
        with tempfile.TemporaryDirectory(prefix='omega-shared-epoch-') as d:
            root=Path(d)/'authority.git'
            env={'PATH':'/usr/bin:/bin','HOME':d,'GIT_CONFIG_NOSYSTEM':'1','GIT_CONFIG_GLOBAL':'/dev/null','LC_ALL':'C'}
            subprocess.run(['/usr/bin/git','init','--bare','--object-format=sha1',str(root)],env=env,check=True,capture_output=True,timeout=10)
            (root/'OMEGA_OFFLINE_LAB').write_text(approved_sha)
            yield cls(root, approved_sha)
    def git(self, *args, data=None):
        env={'PATH':'/usr/bin:/bin','HOME':str(self.root.parent),'GIT_CONFIG_NOSYSTEM':'1','GIT_CONFIG_GLOBAL':'/dev/null','LC_ALL':'C','GIT_TERMINAL_PROMPT':'0'}
        try:
            p=subprocess.run(['/usr/bin/git','--git-dir='+str(self.root),'-c','core.hooksPath=/dev/null',*args],input=data,capture_output=True,env=env,timeout=10)
        except (OSError,subprocess.TimeoutExpired): raise Hold('AUTHORITY_RESULT_UNCERTAIN') from None
        need(p.returncode==0,'AUTHORITY_REJECTED_OR_UNCERTAIN')
        return p.stdout
    def ref(self, day, suffix):
        # Validate date using existing calendar contract's canonical date format.
        import epoch_lease
        epoch_lease.epoch_tag(day)
        need(suffix in ('owner','child','seal'),'REF_SCOPE_INVALID')
        return 'refs/omega-offline-lab/'+day+'/'+suffix
    def read(self, day, suffix):
        ref=self.ref(day,suffix)
        oid=self.git('rev-parse','--verify',ref).decode().strip()
        need(re.fullmatch('[0-9a-f]{40}',oid) is not None,'REF_ID_INVALID')
        raw=self.git('cat-file','blob',oid)
        try: record=json.loads(raw)
        except (ValueError,UnicodeError): raise Hold('RECORD_INVALID') from None
        need(isinstance(record,dict) and canon(record)==raw and record.get('asof')==day and record.get('source_sha')==self.pin and record.get('stage')==suffix and record.get('schema')=='OMEGA_OFFLINE_SHARED_V1','RECORD_SCOPE_INVALID')
        return oid,record
    def create(self, day,suffix,record,parents=(), *, unique_run=None):
        ref=self.ref(day,suffix)
        raw=canon(record)
        oid=self.git('hash-object','-w','--stdin',data=raw).decode().strip()
        need(re.fullmatch('[0-9a-f]{40}',oid) is not None,'OBJECT_INVALID')
        # Real local Git transaction: verify immutable parent references in
        # the SAME transaction as the create-only new ref. Never retry.
        commands=['start']+[f'verify {self.ref(day,s)} {o}' for s,o in parents]+[f'create {ref} {oid}']
        if unique_run is not None:
            need(type(unique_run) is int and 0<unique_run<2**63,'RUN_INVALID')
            run_ref='refs/omega-offline-lab/run/'+str(unique_run)
            commands.append(f'create {run_ref} {oid}')
        commands += ['prepare','commit']
        self.git('update-ref','--stdin',data=('\n'.join(commands)+'\n').encode())
        got,readback=self.read(day,suffix)
        need(got==oid and readback==record,'READBACK_MISMATCH')
        for s,o in parents: need(self.read(day,s)[0]==o,'PARENT_DRIFT')
        if unique_run is not None:
            need(self.git('rev-parse','--verify',run_ref).decode().strip()==oid,'RUN_INDEX_READBACK_MISMATCH')
        return {'state':'LOCAL_'+suffix.upper()+'_READBACK','oid':oid,'production_authority':False,'dispatch':False,'sheet_writes':0,'orders':False}
    def base(self,day,stage,now):
        lr.in_window(day,now)
        return {'schema':'OMEGA_OFFLINE_SHARED_V1','asof':day,'stage':stage,'source_sha':self.pin,'observed_at':lr.utc(now).isoformat()}
    def reserve(self,day,run,kind,*,now,first=None,second=None):
        need(kind in ('PRIMARY','RECOVERY'),'KIND_INVALID')
        record=self.base(day,'owner',now)
        rid,sha,created=lr.identity(run,fp.CHILD_PATH if kind=='PRIMARY' else fp.PARENT_PATH,'schedule',day,now)
        need(sha==self.pin,'SOURCE_PIN_MISMATCH')
        if kind=='RECOVERY':
            for payload in (first,second):
                need(isinstance(payload,dict) and isinstance(payload.get('workflow_runs'),list) and type(payload.get('total_count')) is int and payload['total_count']==len(payload['workflow_runs']),'LISTING_UNVERIFIED')
                need(sf.decision(now,payload['workflow_runs'])==('DISPATCH_ONE_MISSING_SCHEDULE',day),'PRIMARY_ABSENCE_UNPROVEN')
        record.update(kind=kind,run_id=rid,created_at=created)
        return self.create(day,'owner',record,unique_run=rid)
    def child(self,day,parent_id,run,*,now):
        record=self.base(day,'child',now)
        parent_oid,p=self.read(day,'owner')
        rid,sha,created=lr.identity(run,fp.CHILD_PATH,'workflow_dispatch',day,now)
        need(type(parent_id) is int and p.get('kind')=='RECOVERY' and p.get('run_id')==parent_id and rid!=parent_id and sha==self.pin and type(run.get('parent_run_id')) is int and run['parent_run_id']==parent_id and run.get('requested_asof_et')==day and datetime.fromisoformat(created)>=datetime.fromisoformat(p['observed_at']),'CHILD_BINDING_UNVERIFIED')
        record.update(run_id=rid,parent_id=parent_id,parent_oid=parent_oid,created_at=created)
        return self.create(day,'child',record,(('owner',parent_oid),),unique_run=rid)
    def seal(self,day,run_id,*,now):
        record=self.base(day,'seal',now)
        need(type(run_id) is int and run_id>0,'RUN_INVALID')
        po,p=self.read(day,'owner'); parents=[('owner',po)]
        if p.get('kind')=='PRIMARY':
            need(p.get('run_id')==run_id,'WRONG_OWNER')
            source=p
        else:
            need(p.get('kind')=='RECOVERY','OWNER_INVALID')
            co,c=self.read(day,'child')
            need(c.get('run_id')==run_id and c.get('parent_id')==p.get('run_id') and c.get('parent_oid')==po,'WRONG_CHILD')
            parents.append(('child',co));source=c
        need(lr.utc(now)>=datetime.fromisoformat(source['observed_at']),'CLOCK_REVERSED')
        record.update(run_id=run_id,owner_oid=po,child_oid=parents[1][1] if len(parents)>1 else None)
        return self.create(day,'seal',record,parents)
