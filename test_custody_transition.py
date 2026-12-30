import hashlib
import pytest
import custody as c
from sendgrid_suppression import build_suppression_rows, email_hash, stable_event_id


def track(k, raw=False):
    return dict(zip(c.FIELDS[c.TRACK], ["2026-12-30 01:00:00","click",k,"1","test","x","roofing",
        "192.0.2.1" if raw else "", "Mozilla/5.0 Chrome/1 extra" if raw else "Mozilla/5.0 Chrome/1"]))


def sup(h, raw=False):
    return dict(zip(c.FIELDS[c.SUPPRESSION], [h, "bounce recipient@example.com" if raw else "bounce",
        "bounce", "e1", "2026-12-30T00:00:00+00:00"]))


class Memory:
    def __init__(self, path, p, q):
        self.path = path
        self.data = {c.PRIVATE: p, c.PUBLIC: q}
        self.calls = []
        self.fail_public = False
        self.ambiguous_private = False

    def read(self, repo, path):
        assert path == self.path
        value = self.data[repo]
        return value, hashlib.sha1(value.encode()).hexdigest()

    def write(self, repo, path, value, expected):
        assert self.read(repo, path)[1] == expected
        self.calls.append(repo)
        if repo == c.PUBLIC and self.fail_public:
            raise RuntimeError("projection unavailable")
        self.data[repo] = value
        if repo == c.PRIVATE and self.ambiguous_private:
            self.ambiguous_private = False
            raise RuntimeError("ambiguous commit")
        return self.read(repo, path)[1]


def test_projection_keeps_public_prefix_imports_public_ahead():
    a, b = track("a", True), track("b")
    priv = c.serialize(c.TRACK, [a])
    pub = c.serialize(c.TRACK, [c.project(c.TRACK, a), b])
    m = Memory(c.TRACK, priv, pub)
    d = c.DualLedger(m.read, m.write)
    d.reconcile(c.TRACK)
    assert m.calls == [c.PRIVATE]
    assert c.rows(c.TRACK, m.data[c.PRIVATE]) == [a,b]
    assert m.data[c.PUBLIC] == pub


def test_interrupted_projection_tracking_retry_no_duplicate():
    a = track("a", True)
    m = Memory(c.TRACK, c.serialize(c.TRACK,[a]), c.serialize(c.TRACK,[c.project(c.TRACK,a)]))
    d = c.DualLedger(m.read,m.write)
    m.fail_public = True
    with pytest.raises(RuntimeError):
        d.append_tracking([track("b")])
    assert len(c.rows(c.TRACK,m.data[c.PRIVATE])) == 2
    assert len(c.rows(c.TRACK,m.data[c.PUBLIC])) == 1
    m.fail_public = False
    d.append_tracking([track("b")])
    assert len(c.rows(c.TRACK,m.data[c.PRIVATE])) == 2
    assert len(c.rows(c.TRACK,m.data[c.PUBLIC])) == 2
    assert m.calls.count(c.PRIVATE) == 1
    assert "192.0.2.1" not in m.data[c.PUBLIC]


def test_ambiguous_tracking_commit_recovered():
    a = track("a")
    base = c.serialize(c.TRACK,[a])
    m=Memory(c.TRACK,base,base)
    d=c.DualLedger(m.read,m.write)
    m.ambiguous_private=True
    with pytest.raises(RuntimeError):
        d.append_tracking([track("b")])
    d.append_tracking([track("b")])
    assert len(c.rows(c.TRACK,m.data[c.PRIVATE])) == 2
    assert m.calls.count(c.PRIVATE) == 1


def test_divergence_fails_without_write():
    m = Memory(c.TRACK,c.serialize(c.TRACK,[track("a")]),c.serialize(c.TRACK,[track("b")]))
    with pytest.raises(c.CustodyError):
        c.DualLedger(m.read,m.write).reconcile(c.TRACK)
    assert not m.calls


def test_suppressions_union_private_first_and_mirror():
    a,b = sup("a"*64,True),sup("b"*64)
    m=Memory(c.SUPPRESSION,c.serialize(c.SUPPRESSION,[a]),c.serialize(c.SUPPRESSION,[b]))
    d=c.DualLedger(m.read,m.write)
    d.reconcile(c.SUPPRESSION)
    assert m.calls == [c.PRIVATE,c.PUBLIC]
    for repo in (c.PRIVATE,c.PUBLIC):
        assert {r["email_hash"] for r in c.rows(c.SUPPRESSION,m.data[repo])} == {"a"*64,"b"*64}
    assert "recipient@example.com" not in m.data[c.PUBLIC]
    prior, sha=d.reconcile(c.SUPPRESSION)
    with pytest.raises(c.CustodyError):
        d.persist(c.SUPPRESSION,c.serialize(c.SUPPRESSION,[a]),sha)
    assert m.data[c.PRIVATE] == prior


def test_suppression_mirror_failure_replay_reconciles():
    a,b=sup("a"*64),sup("b"*64)
    base=c.serialize(c.SUPPRESSION,[a])
    m=Memory(c.SUPPRESSION,base,base)
    d=c.DualLedger(m.read,m.write)
    _,sha=d.reconcile(c.SUPPRESSION)
    m.fail_public=True
    with pytest.raises(RuntimeError):
        d.persist(c.SUPPRESSION,c.serialize(c.SUPPRESSION,[a,b]),sha)
    m.fail_public=False
    d.reconcile(c.SUPPRESSION)
    assert len(c.rows(c.SUPPRESSION,m.data[c.PUBLIC]))==2
    assert m.calls.count(c.PRIVATE)==1


def test_bad_public_data_never_written():
    m=Memory(c.TRACK,c.serialize(c.TRACK,[track("a",True)]),c.serialize(c.TRACK,[track("a",True)]))
    with pytest.raises(c.CustodyError):
        c.DualLedger(m.read,m.write).reconcile(c.TRACK)
    assert not m.calls


def test_hard_missing_email_refuses_and_missing_event_id_stable():
    with pytest.raises(ValueError):
        build_suppression_rows([{"event":"unsubscribe","email":"invalid"}])
    event={"event":"unsubscribe","email":"x@example.com"}
    one=build_suppression_rows([event])
    assert build_suppression_rows([event],one)==one
    assert c.rows(c.SUPPRESSION,one)[0]["sg_event_id"]==stable_event_id(event)
    assert c.rows(c.SUPPRESSION,one)[0]["email_hash"]==email_hash("x@example.com")


def test_webhook_dual_ack_and_retry_no_duplicate(monkeypatch):
    import app as a
    seed=sup("a"*64)
    initial={c.SUPPRESSION:c.serialize(c.SUPPRESSION,[seed]),c.EVENT:c.serialize(c.EVENT,[]),c.TRACK:c.serialize(c.TRACK,[])}
    data={(repo,path):value for path,value in initial.items() for repo in (c.PRIVATE,c.PUBLIC)}
    order=[]
    fail=[True]
    def read(repo,path):
        value=data[repo,path]
        return value,hashlib.sha1(value.encode()).hexdigest()
    def write(repo,path,value,expected):
        assert read(repo,path)[1]==expected
        order.append((repo,path))
        if fail[0] and repo==c.PUBLIC and path==c.SUPPRESSION:
            raise c.CustodyError("projection unavailable")
        data[repo,path]=value
        return read(repo,path)[1]
    monkeypatch.setattr(a,"CUSTODY_MODE","dual")
    monkeypatch.setattr(a,"_custody",c.DualLedger(read,write))
    monkeypatch.setattr(a,"_verify_sendgrid_signature",lambda _:True)
    client=a.app.test_client()
    event={"event":"unsubscribe","email":"synthetic@example.com","sg_event_id":"evt-1","timestamp":1}
    assert client.post("/api/webhooks/sendgrid/events",json=[event]).status_code==500
    assert order[:2]==[(c.PRIVATE,c.SUPPRESSION),(c.PUBLIC,c.SUPPRESSION)]
    assert not c.rows(c.EVENT,data[c.PRIVATE,c.EVENT])
    assert len(c.rows(c.SUPPRESSION,data[c.PRIVATE,c.SUPPRESSION]))==2
    fail[0]=False
    assert client.post("/api/webhooks/sendgrid/events",json=[event]).status_code==200
    assert client.post("/api/webhooks/sendgrid/events",json=[event]).status_code==200
    for repo in (c.PRIVATE,c.PUBLIC):
        assert len(c.rows(c.EVENT,data[repo,c.EVENT]))==1
        assert len(c.rows(c.SUPPRESSION,data[repo,c.SUPPRESSION]))==2
    assert order.count((c.PRIVATE,c.SUPPRESSION))==1
    assert order.count((c.PRIVATE,c.EVENT))==1
