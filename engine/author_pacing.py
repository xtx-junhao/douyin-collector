"""Per-lane, durable cooldowns for all completed author attempts."""
import json
import os
import time

class AuthorPacing:
    def __init__(self,path,settings,at=None):
        self.path=path
        self.settings=settings
        self.state=json.loads(path.read_text(encoding='utf-8')) if path.exists() else {'authors_processed':0,'next_allowed_at':0}
        at=time.time() if at is None else at
        if self.state.get('pacing_version')!=3:
            if self.state.get('reason') in ('every_12_authors','every_3_authors','between_authors'):
                self.state.update(next_allowed_at=max(self.state.get('periodic_until',0),self.state['finished_at']+30),pause_seconds=30,reason='between_authors')
            self.state.update(pacing_version=3)
            self.state.setdefault('next_periodic_at',at+self.interval())
            self.state.setdefault('periodic_until',0)
            self.save()

    def interval(self):return max(1,float(self.settings.get('author_long_pause_interval_seconds',720)))

    def save(self):
        tmp=self.path.with_suffix('.tmp')
        tmp.write_text(json.dumps(self.state,ensure_ascii=False,indent=2),encoding='utf-8')
        os.replace(tmp,self.path)

    def periodic_remaining(self,at=None):
        at=time.time() if at is None else at
        if at>=self.state['next_periodic_at'] and at>=self.state['periodic_until']:
            duration=max(1,float(self.settings.get('author_long_pause_seconds',180)))
            end=at+duration
            self.state.update(periodic_until=end,next_periodic_at=end+self.interval(),
                              next_allowed_at=max(self.state['next_allowed_at'],end),pause_seconds=duration,reason='every_12_minutes')
            self.save()
        return max(0,self.state['periodic_until']-at)

    def finish(self,author,at=None):
        at=time.time() if at is None else at
        count=self.state['authors_processed']+1
        delay=max(1,float(self.settings.get('between_authors_seconds',30)))
        reason='between_authors'
        self.periodic_remaining(at)
        if self.state['periodic_until']>at+delay:
            delay=self.state['periodic_until']-at;reason='every_12_minutes'
        self.state.update(authors_processed=count,last_author=author,finished_at=at,next_allowed_at=at+delay,pause_seconds=delay,reason=reason)
        self.save()
        return self.state

    def remaining(self,at=None):
        self.periodic_remaining(at)
        return max(0,self.state['next_allowed_at']-(time.time() if at is None else at))
