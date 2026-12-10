"""
fake_4most.py

An in-memory stand-in for the 4MOST transients API, for tests.

    fake = fake_4most.install()

After install(), EVERY request made through submit_transients (POST/PATCH/GET/DELETE, whatever
st.URL_SCHEMA says) is answered by this fake, so a test can never reach the real 4MOST.

fake.fail_mode:
    None             behave like a healthy API (201 on create, 200 on patch/get, 204 on delete)
    'down'           every request raises ConnectionError (nothing is created)
    'lose_response'  POSTs are CREATED, then the response is lost (ReadTimeout) - the case
                     that used to produce duplicates on the next run
    'html_200'       POSTs get HTTP 200 with an HTML "Internal error 500" page; nothing is created
                     (as 4MOST answered an unknown subsurvey, 2026-12-10)

fake.validate (optional): item -> error message or None. If any item of a POST gets a message,
the POST is answered HTTP 200 {"err": message} and nothing is created (as 4MOST answered a blank
classification, 2026-12-10).

fake.key_surveys (optional) emulates one 4FS_WI key per survey, as in production:
    fake.key_surveys = {'s10-token': 15, 's16-token': 46}
  - a request whose token is not listed gets 401;
  - GET only returns that key's survey; PATCH/DELETE of another survey's target gets 404;
  - a POST with an item for another survey gets 403 (nothing created).
  Left empty, every request may see everything (the old behaviour).
fake.forbidden_tokens: requests with these tokens get 401 (an expired key).

fake.ingest(ids=None) plays OSTD: gives targets an ostd_targ_id, an ostd_u_obj_id (a 64-bit
string, as the real API sends it; a target with linked_targ_id reuses its partner's) and a
date_ingested. After that, DELETE of the target is refused (400), as in 4FS_WI.
fake.ignore_filters: GET filters to ignore (to test that callers re-check what they get back).
"""

import datetime
import json
import os
import sys
from urllib.parse import parse_qs, urlsplit

import requests

sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'tides_flows'))
import submit_transients as st

FAKE_URL = "http://fake4most.local/targetCat/transients/"
U_OBJ_BASE = 2 ** 60          # > 2**53: a float would round it


def _response(request, status, body=None):
    r = requests.Response()
    r.status_code = status
    r._content = b'' if body is None else json.dumps(body).encode()
    r.headers['Content-Type'] = 'application/json'
    r.url, r.request = request.url, request
    return r


def _html_response(request, status, html):
    r = requests.Response()
    r.status_code = status
    r._content = html.encode()
    r.headers['Content-Type'] = 'text/html'
    r.url, r.request = request.url, request
    return r


def _now():
    return datetime.datetime.now(datetime.timezone.utc)


class Fake4MOST(requests.adapters.BaseAdapter):
    def __init__(self):
        super().__init__()
        self.targets = {}           # id -> target dict
        self.next_id = 1
        self.next_targ = 900001
        self.next_u_obj = 1
        self.fail_mode = None
        self.calls = []             # (method, url, token) of every request seen
        self.key_surveys = {}
        self.forbidden_tokens = set()
        self.ignore_filters = set()
        self.validate = None

    # ------------------------------------------------------------ OSTD
    def ingest(self, ids=None):
        """Ingest targets (default: all not yet ingested) in id order, partners first."""
        for pk in sorted(ids if ids is not None else self.targets):
            self._ingest_one(pk)

    def _ingest_one(self, pk):
        t = self.targets[pk]
        if t.get('date_ingested'):
            return
        linked = t.get('linked_targ_id')
        if linked is not None and int(linked) in self.targets:
            self._ingest_one(int(linked))
            u_obj = self.targets[int(linked)]['ostd_u_obj_id']
        else:
            u_obj = str(U_OBJ_BASE + self.next_u_obj)
            self.next_u_obj += 1
        t.update(ostd_targ_id=self.next_targ, ostd_u_obj_id=u_obj, date_ingested=_now().isoformat())
        self.next_targ += 1

    # ------------------------------------------------------------ HTTP
    def _survey_of(self, request):
        auth = request.headers.get('Authorization', '')
        token = auth[len('Token '):] if auth.startswith('Token ') else None
        return token, self.key_surveys.get(token)

    def _visible(self, survey, target):
        return survey is None or int(target.get('uploadedfor_survey_id', -1)) == survey

    def send(self, request, **kwargs):
        token, survey = self._survey_of(request)
        self.calls.append((request.method, request.url, token))
        if self.fail_mode == 'down':
            raise requests.exceptions.ConnectionError("fake 4MOST is down")
        if token in self.forbidden_tokens or (self.key_surveys and survey is None):
            return _response(request, 401, {"detail": "Invalid token."})
        url = urlsplit(request.url)
        parts = [p for p in url.path.split('/') if p]
        pk = int(parts[-1]) if parts and parts[-1].isdigit() else None
        body = json.loads(request.body) if request.body else None
        target = self.targets.get(pk)
        if target is not None and not self._visible(survey, target):
            target = None                                   # another survey's target: not found

        if request.method == 'POST':
            items = body if isinstance(body, list) else [body]
            if any(not self._visible(survey, i) for i in items):
                return _response(request, 403, {"detail": "You may not submit for this survey."})
            if self.fail_mode == 'html_200':
                return _html_response(request, 200, "<html><body><h1>Internal error 500</h1></body></html>")
            errors = [e for e in map(self.validate or (lambda i: None), items) if e]
            if errors:
                return _response(request, 200, {"err": errors[0]})
            created = []
            for item in items:
                new = dict(item, id=self.next_id, date_submitted=_now().isoformat(),
                           ostd_targ_id=None, ostd_u_obj_id=None, date_ingested=None)
                self.targets[self.next_id] = new
                self.next_id += 1
                created.append(new)
            if self.fail_mode == 'lose_response':
                raise requests.exceptions.ReadTimeout("fake: created, but the response was lost")
            return _response(request, 201, created if isinstance(body, list) else created[0])
        if request.method == 'PATCH':
            if target is None:
                return _response(request, 404, {"detail": "Not found."})
            target.update(body)
            return _response(request, 200, target)
        if request.method == 'GET':
            if pk is not None:
                return _response(request, 200, target) if target else _response(request, 404, {"detail": "Not found."})
            query = {k: v[0] for k, v in parse_qs(url.query).items() if k not in self.ignore_filters}
            found = [t for t in self.targets.values() if self._visible(survey, t) and self._matches(t, query)]
            return _response(request, 200, {"count": len(found), "next": None, "results": found})
        if request.method == 'DELETE':
            if target is None:
                return _response(request, 404, {"detail": "Not found."})
            if target.get('date_ingested'):
                return _response(request, 400, {"detail": "Already ingested by OSTD: set is_active=False instead."})
            self.targets.pop(pk)
            return _response(request, 204)
        return _response(request, 405, {"detail": "method not allowed"})

    @staticmethod
    def _matches(t, query):
        """The filters our code uses; any other filter is ignored (as Django would with an unknown one)."""
        for k, v in query.items():
            if k in ('name', 'subsurvey', 'uploadedfor_survey_id', 'is_active'):
                value = t.get(k)
                if isinstance(value, bool):
                    value = str(value).lower()
                if str(value).lower() != v.lower():
                    return False
            elif k == 'name__startswith' and not str(t.get('name')).startswith(v):
                return False
            elif k == 'name__contains' and v not in str(t.get('name')):
                return False
            elif k in ('date_ingested__gt', 'date_submitted__gt', 'date_submitted__gte', 'date_submitted__lt'):
                field, op = k.split('__')
                if not t.get(field):
                    return False
                have = datetime.datetime.fromisoformat(t[field])
                want = datetime.datetime.fromisoformat(v.replace('Z', '+00:00'))
                if want.tzinfo is None:
                    want = want.replace(tzinfo=datetime.timezone.utc)
                if not {'gt': have > want, 'gte': have >= want, 'lt': have < want}[op]:
                    return False
        return True

    def close(self):
        pass


def install():
    """Route all submit_transients traffic to a new Fake4MOST and switch st writes on."""
    fake = Fake4MOST()

    def fake_session(username=None, password=None, token=None):
        session = requests.Session()
        if token is not None:
            session.headers.update({"Authorization": f"Token {token}"})
        session.mount('http://', fake)
        session.mount('https://', fake)     # even the production URL ends up here
        return session

    st.get_session = fake_session
    st.URL_SCHEMA = FAKE_URL
    st.WRITES_ALLOWED = True
    return fake
