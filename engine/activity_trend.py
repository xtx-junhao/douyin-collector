"""Minute buckets from durable save events, independent of panel refreshes."""
def buckets(events,now,minutes=60):
    end=int(now//60)*60;start=end-(minutes-1)*60
    points=[{'at':start+i*60,'videos':0,'profiles':0} for i in range(minutes)]
    for at,kind,amount in events:
        if not start<=at<=now:continue
        key={'saved':'videos','profile_saved':'profiles'}.get(kind)
        if key:points[int((at-start)//60)][key]+=max(0,int(amount or 0))
    return points
