import React, { useCallback, useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';

let adminKey = sessionStorage.getItem('bull-admin') || '';

async function call(path, { method = 'GET', body, key = adminKey, headers = {} } = {}) {
  const res = await fetch(path, {
    method,
    headers: { authorization: `Bearer ${key}`, ...(body && { 'content-type': 'application/json' }), ...headers },
    body: body && JSON.stringify(body),
  });
  if (res.status === 204) return null;
  const text = await res.text();
  let data;
  try { data = JSON.parse(text); } catch { data = text; }
  if (!res.ok) throw Object.assign(new Error(data?.error?.message || text || res.statusText), { status: res.status });
  return data;
}

/** Load admin data; `reload` after a change. */
function useData(path) {
  const [state, set] = useState({ data: null, error: '' });
  const reload = useCallback(() => {
    call(path).then((data) => set({ data, error: '' }), (e) => set({ data: null, error: e.message }));
  }, [path]);
  useEffect(reload, [reload]);
  return { ...state, reload };
}

/** Run a change, show its error, then refresh. */
function useAction(reload) {
  const [error, setError] = useState('');
  const run = async (fn) => {
    try { await fn(); setError(''); reload(); return true; } catch (e) { setError(e.message); return false; }
  };
  return [error, run];
}

const Problem = ({ text }) => (text ? <p className="problem" role="alert">{text}</p> : null);

function Remove({ onConfirm, label = 'Delete' }) {
  const [armed, setArmed] = useState(false);
  return (
    <button className={armed ? 'danger' : 'quiet'} onBlur={() => setArmed(false)}
      onClick={() => (armed ? onConfirm() : setArmed(true))}>
      {armed ? `Confirm ${label.toLowerCase()}` : label}
    </button>
  );
}

function Logo({ id, big }) {
  const [missing, setMissing] = useState(false);
  useEffect(() => setMissing(false), [id]);
  const cls = `logo ${big ? 'big' : ''}`;
  if (id === 'routes') return <img className={cls} src="/logo.svg" alt="" />;
  return missing ? <span className={`${cls} letter`} aria-hidden="true">{id.slice(0, 2)}</span>
    : <img className={cls} src={`/logos/${id}`} alt="" loading="lazy" onError={() => setMissing(true)} />;
}

const providerOf = (model) => model.split('/')[0];

const WINDOW = 6; // seconds a finished request stays lit on the map

function Live() {
  const providers = useData('/admin/providers');
  const accounts = useData('/admin/connections');
  const [live, setLive] = useState({ active: {}, recent: [] });
  const [error, setError] = useState('');
  useEffect(() => {
    let stop = false, timer;
    const poll = async () => {
      try { const d = await call('/admin/live'); if (!stop) { setLive(d); setError(''); } }
      catch (e) { if (!stop) setError(e.message); }
      if (!stop) timer = setTimeout(poll, document.hidden ? 5000 : 700);
    };
    poll();
    return () => { stop = true; clearTimeout(timer); };
  }, []);

  const now = Date.now() / 1000;
  const busy = {};
  for (const [name, n] of Object.entries(live.active)) busy[providerOf(name)] = (busy[providerOf(name)] || 0) + n;
  const last = {};
  for (const r of live.recent) if (!last[r.provider]) last[r.provider] = r;
  const ready = (providers.data || []).filter((p) => p.no_auth || accounts.data?.some((a) => a.provider === p.id && a.enabled)).map((p) => p.id);
  // Stable order: a node must not jump around when it becomes active.
  const ids = [...new Set([...ready, ...live.recent.map((r) => r.provider).filter((id) => id !== 'cache'), ...Object.keys(busy)])].slice(0, 14);
  const total = Object.values(busy).reduce((a, b) => a + b, 0);
  const W = 960, H = 540, cx = W / 2, cy = H / 2;
  const nodes = ids.map((id, i) => {
    const a = (i / ids.length) * 2 * Math.PI - Math.PI / 2;
    const x = cx + 370 * Math.cos(a), y = cy + 215 * Math.sin(a);
    const fresh = last[id] && now - last[id].ts < WINDOW ? last[id] : null;
    const state = busy[id] ? 'busy' : fresh ? (fresh.status === 'failed' ? 'failed' : 'done') : 'idle';
    return { id, x, y, state };
  });
  return (
    <>
      <h1>Live</h1>
      <p className="lede">Which provider each request goes to, as it happens.</p>
      <Problem text={providers.error || accounts.error || error} />
      <div className="map">
        <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`${total} requests in flight`}>
          {nodes.map((n) => <path key={n.id} className={`wire ${n.state}`} d={`M${cx},${cy} Q${(cx + n.x) / 2},${n.y} ${n.x},${n.y}`} />)}
          {nodes.map((n) => (
            <g key={n.id} className={`node ${n.state}`} transform={`translate(${n.x - 82},${n.y - 22})`}>
              <rect width="164" height="44" rx="10" />
              <foreignObject x="10" y="10" width="24" height="24"><Logo id={n.id} /></foreignObject>
              <text x="42" y="27">{n.id.length > 15 ? `${n.id.slice(0, 14)}…` : n.id}</text>
              {busy[n.id] > 0 && <circle cx="154" cy="10" r="4" />}
              <title>{n.id}{busy[n.id] ? `: ${busy[n.id]} in flight` : ''}</title>
            </g>
          ))}
          <g className={`hub ${total ? 'busy' : ''}`} transform={`translate(${cx - 80},${cy - 26})`}>
            <rect width="160" height="52" rx="12" />
            <image href="/logo.svg" x="14" y="13" width="26" height="26" />
            <text x="50" y="31">Bull Proxy</text>
            {total > 0 && <g><circle cx="156" cy="4" r="11" /><text className="count" x="156" y="8">{total}</text></g>}
          </g>
        </svg>
      </div>
      <h2 className="group">Latest requests</h2>
      {live.recent.length === 0 && <p className="empty">Nothing yet. Send a chat from Try it or your own client.</p>}
      {live.recent.length > 0 && (
        <div className="scroll"><table>
          <thead><tr><th>Time</th><th>Model</th><th>Result</th><th>Latency</th></tr></thead>
          <tbody>{live.recent.map((r, i) => (
            <tr key={i}><td>{new Date(r.ts * 1000).toLocaleTimeString()}</td><td><code>{r.provider}/{r.model}</code></td>
              <td>{r.status}</td><td>{r.latency_ms == null ? '–' : `${r.latency_ms} ms`}</td></tr>
          ))}</tbody>
        </table></div>
      )}
    </>
  );
}

function Providers() {
  const providers = useData('/admin/providers');
  const accounts = useData('/admin/connections');
  const [tested, setTested] = useState(null);
  const test = async (a) => {
    setTested({ ok: true, text: `Testing ${a.provider}…` });
    try {
      const r = await call(`/admin/connections/${a.id}/test`, { method: 'POST' });
      setTested({ ok: r.ok, text: `${a.provider} (${r.model}): ${r.message} · ${r.status} · ${r.latency_ms} ms` });
    } catch (e) { setTested({ ok: false, text: e.message }); }
  };
  const catalog = useData('/admin/catalog');
  const [error, run] = useAction(() => { accounts.reload(); providers.reload(); catalog.reload(); });
  const [picked, setPicked] = useState(() => sessionStorage.getItem('bull-pick') || '');
  const [find, setFind] = useState('');
  const [form, setForm] = useState({ name: '', api_key: '', priority: 100 });
  const [custom, setCustom] = useState({ id: '', url: '', format: 'openai', no_auth: false });
  const panel = useRef(null);
  const bind = (state, set, k) => ({ value: state[k], onChange: (e) => set({ ...state, [k]: e.target.value }) });
  useEffect(() => { sessionStorage.removeItem('bull-pick'); }, []);
  useEffect(() => { if (picked) panel.current?.scrollIntoView({ block: 'nearest' }); }, [picked, providers.data]);
  const addKey = async (e) => {
    e.preventDefault();
    if (await run(() => call('/admin/connections', { method: 'POST', body: { ...form, provider: picked, priority: Number(form.priority) } }))) setForm({ ...form, name: '', api_key: '' });
  };
  const addCustom = async (e) => {
    e.preventDefault();
    if (await run(() => call('/admin/providers', { method: 'POST', body: custom }))) setCustom({ id: '', url: '', format: 'openai', no_auth: false });
  };
  const keys = (id) => accounts.data?.filter((a) => a.provider === id && a.enabled).length || 0;
  const info = (id) => {
    const list = catalog.data?.filter((m) => m.provider === id) || [];
    return { total: list.length, free: list.filter((m) => m.free).length };
  };
  const ready = (p) => p.no_auth || keys(p.id) > 0;
  const all = (providers.data || []).filter((p) => p.id.includes(find.trim().toLowerCase()));
  const groups = [
    ['Ready to use', all.filter(ready)],
    ['Have free models, need your key', all.filter((p) => !ready(p) && info(p.id).free > 0)],
    ['Need your key', all.filter((p) => !ready(p) && info(p.id).free === 0)],
  ];
  const pages = [usePage(groups[0][1], 12, find), usePage(groups[1][1], 12, find), usePage(groups[2][1], 12, find)];
  const keyPages = usePage(accounts.data || [], 10);
  return (
    <>
      <h1>Providers</h1>
      <p className="lede">{providers.data?.length ?? '…'} providers. Pick one to add a key to it.</p>
      <Problem text={providers.error || accounts.error || catalog.error || error} />
      <input aria-label="Search providers" value={find} onChange={(e) => setFind(e.target.value)} placeholder="Search providers" />
      {picked && (
        <form className="panel" onSubmit={addKey} ref={panel}>
          <h2 className="withlogo"><Logo id={picked} big />Add a key to {picked}</h2>
          <label>API key<input type="password" autoComplete="new-password" {...bind(form, setForm, 'api_key')} /></label>
          <label>Label<input {...bind(form, setForm, 'name')} placeholder="personal" /></label>
          <label>Priority (lower is used first)<input type="number" {...bind(form, setForm, 'priority')} /></label>
          <div className="actions"><button>Add key</button><button type="button" className="quiet" onClick={() => setPicked('')}>Close</button></div>
        </form>
      )}
      {groups.map(([title, items], g) => items.length > 0 && (
        <section key={title}>
          <h2 className="group">{title}<small>{items.length}</small></h2>
          <div className="cards">
            {pages[g].items.map((p) => {
              const { total, free } = info(p.id);
              return (
                <button key={p.id} className="card" aria-pressed={picked === p.id} onClick={() => setPicked(p.id)}>
                  <Logo id={p.id} big />
                  <span>
                    <strong>{p.id}</strong>
                    <small>{!catalog.data ? 'loading models…' : `${total} model${total === 1 ? '' : 's'}${free ? ` · ${free} free` : ''}`}</small>
                    <small>{p.no_auth ? 'no key needed' : `${keys(p.id)} key${keys(p.id) === 1 ? '' : 's'}`}</small>
                  </span>
                  {ready(p) && <span className="dot" title="ready" />}
                </button>
              );
            })}
          </div>
          <Pager p={pages[g]} />
        </section>
      ))}
      {accounts.data?.length > 0 && (
        <div className="scroll">
          <h2 className="group">Your keys</h2>
          {tested && <p role="status" className={tested.ok ? 'muted' : 'problem'}>{tested.text}</p>}
          <table>
            <thead><tr><th>Provider</th><th>Label</th><th>Key</th><th>Priority</th><th></th></tr></thead>
            <tbody>
              {keyPages.items.map((a) => (
                <tr key={a.id} className={a.enabled ? '' : 'off'}>
                  <td><span className="who"><Logo id={a.provider} />{a.provider}</span></td><td>{a.name}</td><td><code>{a.key}</code></td><td>{a.priority}</td>
                  <td className="actions">
                    <button className="quiet" title="Sends one tiny request with this key" onClick={() => test(a)}>Test</button>
                    <button className="quiet" onClick={() => run(() => call(`/admin/connections/${a.id}`, { method: 'PATCH', body: { enabled: !a.enabled } }))}>{a.enabled ? 'Turn off' : 'Turn on'}</button>
                    <Remove label="Delete key" onConfirm={() => run(() => call(`/admin/connections/${a.id}`, { method: 'DELETE' }))} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <Pager p={keyPages} />
        </div>
      )}
      <form className="panel" onSubmit={addCustom}>
        <h2>Add your own provider</h2>
        <label>Short name<input {...bind(custom, setCustom, 'id')} placeholder="myserver" required /></label>
        <label>Full chat URL<input {...bind(custom, setCustom, 'url')} placeholder="https://host/v1/chat/completions" required /></label>
        <label>API style<select {...bind(custom, setCustom, 'format')}><option value="openai">OpenAI</option><option value="claude">Claude</option><option value="gemini">Gemini</option></select></label>
        <label className="check"><input type="checkbox" checked={custom.no_auth} onChange={(e) => setCustom({ ...custom, no_auth: e.target.checked })} />Needs no key</label>
        <div className="actions"><button>Add provider</button></div>
      </form>
    </>
  );
}

// Client-side paging; `reset` sends you back to page 1 when a search or selection changes.
function usePage(items, size, reset = '') {
  const [at, setAt] = useState({ page: 0, reset });
  const last = Math.max(0, Math.ceil(items.length / size) - 1);
  const page = Math.min(at.reset === reset ? at.page : 0, last);
  return { items: items.slice(page * size, (page + 1) * size), page, last, total: items.length, size, go: (n) => setAt({ page: n, reset }) };
}

function Pager({ p }) {
  if (p.last === 0) return null;
  return (
    <div className="pager">
      <button type="button" className="quiet" disabled={p.page === 0} onClick={() => p.go(p.page - 1)}>Previous</button>
      <span>{p.page * p.size + 1}–{p.page * p.size + p.items.length} of {p.total.toLocaleString()} · page {p.page + 1} of {p.last + 1}</span>
      <button type="button" className="quiet" disabled={p.page === p.last} onClick={() => p.go(p.page + 1)}>Next</button>
    </div>
  );
}

function ModelPicker({ models, value, onChange, onAddKey }) {
  const [open, setOpen] = useState(false);
  const [find, setFind] = useState('');
  const [freeOnly, setFreeOnly] = useState(false);
  const words = find.toLowerCase().split(/\s+/).filter(Boolean);
  const shown = models.filter((m) => (!freeOnly || m.free) && words.every((w) => m.id.toLowerCase().includes(w)));
  const groups = [...new Set(shown.map((m) => m.provider))]
    .map((name) => {
      const items = shown.filter((m) => m.provider === name).sort((a, b) => b.ready - a.ready || b.free - a.free);
      return { name, items, ready: items.some((m) => m.ready) };
    })
    .sort((a, b) => Number(b.ready) - Number(a.ready));
  const pager = usePage(groups.flatMap((g) => g.items), 50, `${find}|${freeOnly}`);
  const visible = groups
    .map((g) => ({ ...g, count: g.items.length, items: g.items.filter((m) => pager.items.includes(m)) }))
    .filter((g) => g.items.length);
  return (
    <div className="picker" onKeyDown={(e) => e.key === 'Escape' && setOpen(false)}>
      <button type="button" aria-expanded={open} onClick={() => setOpen(!open)}>
        {value && <Logo id={providerOf(value) === value ? 'routes' : providerOf(value)} />}
        <span>{value || 'Choose a model'}</span>
        <em>{models.filter((m) => m.ready).length} ready of {models.length} ▾</em>
      </button>
      {open && (
        <div className="drop">
          <div className="tools">
            <input autoFocus aria-label="Search models" value={find} onChange={(e) => setFind(e.target.value)} placeholder="Search: llama, qwen free, groq…" />
            <label className="check"><input type="checkbox" checked={freeOnly} onChange={(e) => setFreeOnly(e.target.checked)} />Free only</label>
          </div>
          <div className="options" role="listbox">
            {groups.length === 0 && <p className="empty">No model matches.</p>}
            {visible.map((g) => (
              <React.Fragment key={g.name}>
                <h3><Logo id={g.name} />{g.name} · {g.count}{!g.ready && <button type="button" className="quiet" onClick={() => onAddKey(g.name)}>Add key</button>}</h3>
                {g.items.map((m) => (
                  <button type="button" role="option" aria-selected={m.id === value} className="opt" key={m.id} disabled={!m.ready} onClick={() => { onChange(m.id); setOpen(false); }}>
                    <span>{g.name === 'routes' ? m.id : m.id.slice(g.name.length + 1)}</span>
                    {m.free && <span className="badge">free</span>}
                  </button>
                ))}
              </React.Fragment>
            ))}
          </div>
          <Pager p={pager} />
        </div>
      )}
    </div>
  );
}

function Playground() {
  const [model, setModel] = useState('');
  const [session, setSession] = useState(() => `chat-${Date.now().toString(36)}`);
  const [log, setLog] = useState([]);
  const [text, setText] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [models, setModels] = useState(null);
  const key = useRef('');
  useEffect(() => {
    call('/admin/gateway-key').then(async (k) => {
      key.current = k.api_key;
      const list = await call('/admin/catalog');
      const routes = await call('/v1/models', { key: k.api_key });
      const all = [...routes.data.filter((m) => m.owned_by === 'combo').map((m) => ({ id: m.id, provider: 'routes', ready: true, free: false })), ...list];
      setModels(all);
      setModel((current) => current || (all.find((m) => m.ready && m.free) || all.find((m) => m.ready))?.id || '');
    }).catch((e) => { setError(e.message); setModels([]); });
  }, []);
  const addKey = (provider) => { sessionStorage.setItem('bull-pick', provider); location.hash = 'Providers'; };
  const send = async (e) => {
    e.preventDefault();
    const content = text.trim();
    if (!content || busy) return;
    setBusy(true); setError(''); setText('');
    setLog((l) => [...l, { role: 'you', content }]);
    try {
      // Only the new message is sent: the router supplies the earlier turns from the session.
      const r = await call('/v1/chat/completions', { method: 'POST', key: key.current, headers: { 'x-session-id': session }, body: { model, messages: [{ role: 'user', content }] } });
      setLog((l) => [...l, { role: model, content: r.choices?.[0]?.message?.content || '(empty reply)' }]);
    } catch (err) {
      const why = { 429: 'is rate-limited right now', 404: 'is not being served right now', 401: 'needs a key', 402: 'needs a paid account' }[err.status];
      setError(why ? `${model} ${why}. Pick another model.` : err.message.slice(0, 200));
      setLog((l) => l.slice(0, -1));
      setText(content);
    }
    setBusy(false);
  };
  return (
    <>
      <h1>Try it</h1>
      <p className="lede">Change the model halfway through. The next one reads the same conversation.</p>
      {models ? <ModelPicker models={models} value={model} onChange={setModel} onAddKey={addKey} /> : <p className="empty">Loading models from every provider…</p>}
      <label>Conversation ID<input value={session} onChange={(e) => { setSession(e.target.value); setLog([]); }} /></label>
      <div className="chat" aria-live="polite">
        {log.map((m, i) => <div key={i} className={m.role === 'you' ? 'me' : 'them'}><small>{m.role}</small>{m.content}</div>)}
        {busy && <div className="them"><small>{model}</small>Waiting for a reply…</div>}
      </div>
      <Problem text={error} />
      <form className="composer" onSubmit={send}>
        <input aria-label="Message" value={text} onChange={(e) => setText(e.target.value)} placeholder="Say something" />
        <button disabled={busy || !model}>Send</button>
      </form>
    </>
  );
}

function Sessions() {
  const list = useData('/admin/sessions');
  const [open, setOpen] = useState(null);
  const paged = usePage(list.data || [], 10);
  const talk = usePage(open?.messages || [], 10, open?.id);
  const [error, run] = useAction(() => { list.reload(); setOpen(null); });
  const show = (id) => call(`/admin/sessions/${encodeURIComponent(id)}`).then((messages) => setOpen({ id, messages }));
  const say = (m) => (typeof m.content === 'string' ? m.content : JSON.stringify(m.content ?? m.tool_calls));
  return (
    <>
      <h1>Shared memory</h1>
      <p className="lede">Conversations saved under an ID. Any client that sends the same <code>x-session-id</code> header continues one.</p>
      <Problem text={list.error || error} />
      {list.data?.length === 0 && <p className="empty">Nothing saved yet. Send a message from Try it.</p>}
      {list.data?.length > 0 && (
        <table>
          <thead><tr><th>ID</th><th>Messages</th><th>Last used</th><th></th></tr></thead>
          <tbody>{paged.items.map((s) => (
            <tr key={s.id}>
              <td><code>{s.id}</code></td><td>{s.messages}</td><td>{new Date(s.updated * 1000).toLocaleString()}</td>
              <td className="actions">
                <button className="quiet" onClick={() => show(s.id)}>Read</button>
                <Remove label="Delete memory" onConfirm={() => run(() => call(`/admin/sessions/${encodeURIComponent(s.id)}`, { method: 'DELETE' }))} />
              </td>
            </tr>
          ))}</tbody>
        </table>
      )}
      <Pager p={paged} />
      {open && <><div className="chat">{talk.items.map((m, i) => <div key={i} className={m.role === 'user' ? 'me' : 'them'}><small>{m.role}</small>{say(m)}</div>)}</div><Pager p={talk} /></>}
    </>
  );
}

function Usage() {
  const usage = useData('/admin/usage');
  const recent = useData('/admin/usage/recent');
  const daily = useData('/admin/usage/daily');
  const rows = usage.data || [];
  const sum = (list, key) => list.reduce((t, r) => t + r[key], 0);
  const requests = sum(rows, 'requests');
  const failed = sum(rows.filter((r) => r.status === 'failed'), 'requests');
  const stats = [
    ['Requests', requests],
    ['Success rate', requests ? `${Math.round(((requests - failed) / requests) * 100)}%` : '–'],
    ['Tokens in', sum(rows, 'input_tokens')],
    ['Tokens out', sum(rows, 'output_tokens')],
  ];
  const top = Math.max(1, ...rows.map((r) => r.requests));
  const days = daily.data || [];
  const peak = Math.max(1, ...days.map((d) => d.requests));
  const n = (v) => v.toLocaleString();
  const byModel = usePage(rows, 10);
  const latest = usePage(recent.data || [], 10);
  const catalog = useData('/admin/catalog');
  // Only these publish prices in dollars per token, so only their cost is known.
  const priced = ['openrouter', 'kilo-gateway', 'vercel-ai-gateway'];
  const cost = (r) => {
    const m = (catalog.data || []).find((x) => x.provider === r.provider && x.id.endsWith(r.model));
    if (r.status === 'cached' || m?.free) return '$0';
    if (!m?.price || !priced.includes(r.provider)) return 'unknown';
    return `$${(m.price[0] * r.input_tokens + m.price[1] * r.output_tokens).toFixed(5)}`;
  };
  return (
    <>
      <h1>Usage</h1>
      <p className="lede">Requests and tokens since this router was set up.</p>
      <Problem text={usage.error || recent.error || daily.error} />
      <div className="actions"><button className="quiet" onClick={() => { usage.reload(); recent.reload(); daily.reload(); }}>Refresh</button></div>
      <div className="stats">{stats.map(([label, value]) => <div key={label}><small>{label}</small><strong>{typeof value === 'number' ? n(value) : value}</strong></div>)}</div>
      {usage.data?.length === 0 && <p className="empty">No requests yet.</p>}
      {rows.length > 0 && (
        <>
          <h2 className="group">Requests per day <small>last 14 days, UTC</small></h2>
          <div className="days">{days.map((d) => (
            <div key={d.day} title={`${d.requests} requests, ${d.failed} failed`}>
              <span>{d.requests}</span>
              <i style={{ height: `${(d.requests / peak) * 90}px` }}><b style={{ height: `${(d.failed / d.requests) * 100}%` }} /></i>
              <small>{new Date(d.day * 1000).toLocaleDateString(undefined, { month: 'short', day: 'numeric', timeZone: 'UTC' })}</small>
            </div>
          ))}</div>
          <h2 className="group">By model</h2>
          <div className="scroll"><table>
            <thead><tr><th>Model</th><th>Result</th><th>Requests</th><th>Tokens in</th><th>Tokens out</th></tr></thead>
            <tbody>{byModel.items.map((r) => (
              <tr key={`${r.provider}/${r.model}/${r.status}`}>
                <td><span className="who"><Logo id={r.provider} /><code>{r.provider}/{r.model}</code></span><div className="bar" style={{ width: `${(r.requests / top) * 100}%` }} /></td>
                <td className={r.status === 'failed' ? 'problem' : ''}>{r.status}</td><td>{n(r.requests)}</td><td>{n(r.input_tokens)}</td><td>{n(r.output_tokens)}</td>
              </tr>
            ))}</tbody>
          </table></div>
          <Pager p={byModel} />
          <h2 className="group">Recent requests <small>newest 500</small></h2>
          <div className="scroll"><table>
            <thead><tr><th>Time</th><th>Model</th><th>Result</th><th>Latency</th><th>Tokens in</th><th>Tokens out</th><th>Cost</th></tr></thead>
            <tbody>{latest.items.map((r, i) => (
              <tr key={i}>
                <td>{new Date(r.ts * 1000).toLocaleString()}</td>
                <td><span className="who"><Logo id={r.provider} /><code>{r.provider}/{r.model}</code></span></td>
                <td className={r.status === 'failed' ? 'problem' : ''} title={r.error || ''}>{r.status}{r.fallback ? ' (fallback)' : ''}{r.error && <small className="why">{r.error.slice(0, 80)}</small>}</td>
                <td>{r.latency_ms == null ? '–' : `${n(r.latency_ms)} ms`}</td><td>{n(r.input_tokens)}</td><td>{n(r.output_tokens)}</td><td>{cost(r)}</td>
              </tr>
            ))}</tbody>
          </table></div>
          <Pager p={latest} />
        </>
      )}
    </>
  );
}

function Connect() {
  const { data, error } = useData('/admin/gateway-key');
  const [shown, setShown] = useState(false);
  const base = `${location.origin}/v1`;
  const key = shown && data ? data.api_key : '<gateway key>';
  const setups = [
    ['Claude Code', `export ANTHROPIC_BASE_URL=${location.origin}\nexport ANTHROPIC_AUTH_TOKEN=${key}\nexport ANTHROPIC_MODEL=auto\nclaude`],
    ['Codex (~/.codex/config.toml)', `model = "auto"\nmodel_provider = "bullproxy"\n\n[model_providers.bullproxy]\nname = "Bull Proxy"\nbase_url = "${base}"\nwire_api = "responses"\nexperimental_bearer_token = "${key}"`],
    ['Cline', `API Provider: OpenAI Compatible\nBase URL: ${base}\nAPI Key: ${key}\nModel ID: auto`],
    ['Cursor', `Settings > Models > OpenAI API Key: ${key}\nOverride OpenAI Base URL: <public https URL>/v1\n(Cursor calls from its own servers, so it cannot reach 127.0.0.1.)`],
  ];
  return (
    <>
      <h1>Connect a client</h1>
      <p className="lede">Point Cursor, Cline, Codex or any OpenAI compatible tool at these. Claude Code uses <code>{location.origin}</code> as its base URL.</p>
      <Problem text={error} />
      <div className="panel">
        <label>Base URL<input readOnly value={base} /></label>
        <label>Gateway key<input readOnly type={shown ? 'text' : 'password'} value={data?.api_key || ''} /></label>
        <div className="actions">
          <button className="quiet" onClick={() => setShown(!shown)}>{shown ? 'Hide key' : 'Show key'}</button>
          <button onClick={() => navigator.clipboard.writeText(data?.api_key || '')}>Copy key</button>
        </div>
      </div>
      {setups.map(([tool, text]) => (
        <div className="panel" key={tool}>
          <h2>{tool}</h2>
          <pre className="wide">{text}</pre>
          <div className="actions"><button className="quiet" onClick={() => navigator.clipboard.writeText(text.replaceAll('<gateway key>', data?.api_key || ''))}>Copy</button></div>
        </div>
      ))}
    </>
  );
}

const LEVELS = { caveman: ['lite', 'full', 'ultra', 'wenyan-lite', 'wenyan', 'wenyan-ultra'], ponytail: ['lite', 'full', 'ultra'] };

function Savers() {
  const { data, error } = useData('/admin/settings');
  const [form, setForm] = useState(null);
  const [note, setNote] = useState('');
  const [failed, save] = useAction(() => {});
  useEffect(() => { if (data) setForm(data.settings); }, [data]);
  const set = (key, value) => { setNote(''); setForm((f) => ({ ...f, [key]: value })); };
  const toggle = (key, label) => (
    <label className="check"><input type="checkbox" checked={form[key]} onChange={(e) => set(key, e.target.checked)} />{label}</label>
  );
  const level = (name) => (
    <label>Level<select value={form[`${name}_level`]} onChange={(e) => set(`${name}_level`, e.target.value)}>
      {LEVELS[name].map((l) => <option key={l}>{l}</option>)}
    </select></label>
  );
  const pair = (i, key, value) => set('custom_prompt_pairs', form.custom_prompt_pairs.map((x, n) => (n === i ? { ...x, [key]: value } : x)));
  const submit = async (e) => {
    e.preventDefault();
    if (await save(() => call('/admin/settings', { method: 'PUT', body: form }))) setNote('Saved.');
  };
  return (
    <>
      <h1>Token savers</h1>
      <p className="lede">Applied to every chat request. A client can skip them with the header <code>x-token-saver: off</code>.</p>
      <Problem text={error || failed} />
      {form && (
        <form onSubmit={submit}>
          <div className="panel">
            <h2>Shrink tool output (RTK)</h2>
            <p className="muted">Shortens logs, file lists and test output before they reach the model. {data.bytes_saved.toLocaleString()} bytes removed since the server started.</p>
            {toggle('rtk', 'On')}
          </div>
          <div className="panel">
            <h2>Shorter replies</h2>
            <p className="muted">These add instructions to every request, so input grows. You save only when replies get shorter.</p>
            {toggle('caveman', 'Caveman: terse wording')}{level('caveman')}
            {toggle('ponytail', 'Ponytail: less code')}{level('ponytail')}
          </div>
          <div className="panel">
            <h2>Custom prompt</h2>
            {toggle('custom_prompt', 'On')}
            <label className="wide">System instruction<textarea rows="4" value={form.custom_prompt_text} onChange={(e) => set('custom_prompt_text', e.target.value)} /></label>
            {form.custom_prompt_pairs.map((x, i) => (
              <div className="pair wide" key={i}>
                <label>Example question<input value={x.user} onChange={(e) => pair(i, 'user', e.target.value)} /></label>
                <label>Example answer<input value={x.assistant} onChange={(e) => pair(i, 'assistant', e.target.value)} /></label>
                <button type="button" className="quiet" onClick={() => set('custom_prompt_pairs', form.custom_prompt_pairs.filter((_, n) => n !== i))}>Remove</button>
              </div>
            ))}
            <div className="actions"><button type="button" className="quiet" onClick={() => set('custom_prompt_pairs', [...form.custom_prompt_pairs, { user: '', assistant: '' }])}>Add example</button></div>
          </div>
          <div className="panel">
            <h2>Headroom</h2>
            <p className="muted">Sends messages to a Headroom server you run yourself. If it fails, the request goes through unchanged. OpenAI format clients only.</p>
            {toggle('headroom', 'On')}
            {toggle('headroom_user_messages', 'Compress my messages too')}
            <label>Server URL<input value={form.headroom_url} onChange={(e) => set('headroom_url', e.target.value)} /></label>
            <label>Timeout (ms)<input type="number" min="100" value={form.headroom_timeout_ms} onChange={(e) => set('headroom_timeout_ms', Number(e.target.value))} /></label>
          </div>
          <div className="actions"><button>Save settings</button><span role="status">{note}</span></div>
        </form>
      )}
    </>
  );
}

const pairs = (text, sep) => Object.fromEntries(text.split('\n').filter((l) => l.includes(sep)).map((l) => [l.slice(0, l.indexOf(sep)).trim(), l.slice(l.indexOf(sep) + 1).trim()]));

function Mcp() {
  const { data, error, reload } = useData('/admin/mcp');
  const [f, setF] = useState({ name: '', kind: 'http', url: '', headers: '', command: '', args: '', env: '' });
  const [failed, run] = useAction(reload);
  const field = (k) => ({ value: f[k], onChange: (e) => setF({ ...f, [k]: e.target.value }) });
  const add = async (e) => {
    e.preventDefault();
    const body = f.kind === 'http' ? { name: f.name, url: f.url, headers: pairs(f.headers, ':') }
      : { name: f.name, command: f.command, args: f.args.split('\n').filter(Boolean), env: pairs(f.env, '=') };
    if (await run(() => call('/admin/mcp', { method: 'POST', body }))) setF({ ...f, name: '', url: '', headers: '', command: '', args: '', env: '' });
  };
  const path = (name) => `/admin/mcp/${encodeURIComponent(name)}`;
  return (
    <form className="panel" onSubmit={add}>
      <h2>MCP gateway</h2>
      <p className="muted">Point an MCP client at <code>{location.origin}/mcp</code> with your gateway key. Tools are named <code>server__tool</code>. Guardrails do not check MCP traffic.</p>
      <Problem text={error || failed} />
      {data?.map((s) => (
        <div key={s.name} className="wide">
          <p><strong>{s.name}</strong> <code>{s.url || [s.command, ...(s.args || [])].join(' ')}</code></p>
          <p className={s.error ? 'problem' : 'muted'}>{!s.enabled ? 'Off' : s.error || `${s.tools.length} tools: ${s.tools.join(', ')}`}</p>
          <div className="actions">
            <button type="button" className="quiet" onClick={() => run(() => call(path(s.name), { method: 'PATCH', body: { enabled: !s.enabled } }))}>{s.enabled ? 'Turn off' : 'Turn on'}</button>
            <Remove onConfirm={() => run(() => call(path(s.name), { method: 'DELETE' }))} />
          </div>
        </div>
      ))}
      <label>Short name<input {...field('name')} required /></label>
      <label>Type<select {...field('kind')}><option value="http">Web address</option><option value="stdio">Command on this computer</option></select></label>
      {f.kind === 'http' ? <>
        <label>URL<input {...field('url')} placeholder="https://host/mcp" required /></label>
        <label>Headers, one per line<textarea {...field('headers')} placeholder="Authorization: Bearer ..." /></label>
      </> : <>
        <p className="problem">This runs the program with your user account. Add only programs you trust.</p>
        <label>Program<input {...field('command')} placeholder="npx" required /></label>
        <label>Arguments, one per line<textarea {...field('args')} placeholder={'-y\n@modelcontextprotocol/server-everything'} /></label>
        <label>Environment, one per line<textarea {...field('env')} placeholder="API_TOKEN=..." /></label>
      </>}
      <div className="actions"><button>Add server</button></div>
    </form>
  );
}

function Settings() {
  const { data, error, reload } = useData('/admin/settings');
  const [form, setForm] = useState(null);
  const [note, setNote] = useState('');
  const [keys, setKeys] = useState(false);
  const [failed, run] = useAction(() => {});
  useEffect(() => { if (data) setForm(data.settings); }, [data]);
  const set = (k, v) => { setNote(''); setForm((f) => ({ ...f, [k]: v })); };
  const number = (k, label) => <label>{label}<input type="number" min="0" value={form[k]} onChange={(e) => set(k, Number(e.target.value))} /></label>;
  const check = (k, label) => <label className="check"><input type="checkbox" checked={form[k]} onChange={(e) => set(k, e.target.checked)} />{label}</label>;
  const text = (k, label, placeholder) => <label>{label}<input value={form[k]} placeholder={placeholder} onChange={(e) => set(k, e.target.value)} /></label>;
  const select = (k, label, options) => <label>{label}<select value={form[k]} onChange={(e) => set(k, e.target.value)}>{options.map(([v, t]) => <option key={v} value={v}>{t}</option>)}</select></label>;
  const submit = async (e) => {
    e.preventDefault();
    if (await run(() => call('/admin/settings', { method: 'PUT', body: form }))) setNote('Saved.');
  };
  const download = () => run(async () => {
    const config = await call(`/admin/export${keys ? '?keys=1' : ''}`);
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([JSON.stringify(config, null, 2)], { type: 'application/json' }));
    a.download = 'bullproxy-config.json';
    a.click();
    URL.revokeObjectURL(a.href);
  });
  const upload = async (e) => {
    const file = e.target.files[0];
    e.target.value = '';
    if (!file) return;
    await run(async () => {
      const r = await call('/admin/import', { method: 'POST', body: JSON.parse(await file.text()) });
      setNote(`Imported: ${JSON.stringify(r)}`);
      reload();
    });
  };
  return (
    <>
      <h1>Settings</h1>
      <p className="lede">Routing, limits, privacy, cache, backup.</p>
      <Problem text={error || failed} />
      {form && (
        <form onSubmit={submit}>
          <div className="panel">
            <h2>Daily limit</h2>
            <p className="muted">0 means no limit. Resets at midnight UTC.</p>
            {number('daily_request_limit', 'Requests per day')}{number('daily_token_limit', 'Tokens per day')}
          </div>
          <div className="panel">
            <h2>Response cache</h2>
            <p className="muted">An identical non-streaming request gets the saved reply. Chats with a session ID are never cached.</p>
            <label className="check"><input type="checkbox" checked={form.cache} onChange={(e) => set('cache', e.target.checked)} />On</label>
            {number('cache_ttl_secs', 'Keep for (seconds)')}
          </div>
          <div className="panel">
            <h2>Hedging</h2>
            <p className="muted">If the first provider is slow for 5 seconds, a second one is also asked. This can cost extra tokens, mostly on long non-streaming replies.</p>
            <label>When<select value={form.hedge} onChange={(e) => set('hedge', e.target.value)}>
              <option value="always">Always</option><option value="stream">Streaming only</option><option value="off">Off</option>
            </select></label>
          </div>
          <div className="panel">
            <h2>Routing</h2>
            <p className="muted">How to order providers. Fallback still applies to every choice. Besides <code>auto</code>, clients can ask for <code>auto/fast</code>, <code>auto/cheap</code>, <code>auto/coding</code>, <code>auto/smart</code> or <code>auto/offline</code>.</p>
            {select('strategy', 'Order', [['priority', 'Priority'], ['round-robin', 'Round robin'], ['sticky', 'Sticky'], ['weighted', 'Weighted'], ['least-busy', 'Least busy'], ['latency', 'Lowest latency'], ['cheapest', 'Cheapest']])}
            {form.strategy === 'weighted' && text('weights', 'Weights', 'groq=3, openrouter=1')}
            {check('auto_paid', 'Let auto routes use paid models')}
          </div>
          <div className="panel">
            <h2>Daily budget</h2>
            <p className="muted">US dollars, 0 means no budget. Spent today: ${(data.spent_today || 0).toFixed(4)}. Only OpenRouter, Kilo and Vercel publish prices here; {data.unpriced_today || 0} requests today had no known price and are not counted.</p>
            <label>Dollars per day<input type="number" min="0" step="0.01" value={form.daily_usd_limit} onChange={(e) => set('daily_usd_limit', Number(e.target.value))} /></label>
          </div>
          <div className="panel">
            <h2>Guardrails</h2>
            <p className="muted">Checks requests, including tool results, before they are stored or sent. Replies are not filtered.</p>
            {select('guard', 'Mode', [['off', 'Off'], ['mask', 'Mask matches'], ['block', 'Block the request']])}
            {form.guard !== 'off' && <>{check('guard_secrets', 'API keys and private keys')}{check('guard_emails', 'Email addresses')}{check('guard_cards', 'Card numbers')}{text('guard_words', 'Your own words, comma separated', 'project-x, codename')}</>}
          </div>
          <div className="panel">
            <h2>Summaries for long chats</h2>
            <p className="muted">Older turns are sent as a summary; the last turns stay whole and stored history is untouched. Writing a summary is an extra request that costs tokens.</p>
            {check('summary', 'On')}
            {form.summary && <>{number('summary_after_tokens', 'Summarise past this many tokens')}{text('summary_model', 'Model for summaries', 'auto')}</>}
          </div>
          <div className="panel">
            <h2>Semantic cache</h2>
            <p className="muted">Reuses a reply for a reworded single question (no tools, no session). Each question is sent to your embeddings provider.</p>
            {check('semantic_cache', 'On')}
            {form.semantic_cache && <>{text('semantic_model', 'Embeddings model', 'openai/text-embedding-3-small')}<label>Similarity needed (0.8 to 1)<input type="number" min="0.8" max="1" step="0.01" value={form.semantic_threshold} onChange={(e) => set('semantic_threshold', Number(e.target.value))} /></label></>}
          </div>
          <div className="actions"><button>Save settings</button></div>
        </form>
      )}
      <Mcp />
      <div className="panel">
        <h2>Backup</h2>
        <p className="muted">Providers and settings. A file with keys holds them as plain text.</p>
        <label className="check"><input type="checkbox" checked={keys} onChange={(e) => setKeys(e.target.checked)} />Include provider keys</label>
        <div className="actions"><button type="button" onClick={download}>Export</button></div>
        <label>Import a file<input type="file" accept="application/json" onChange={upload} /></label>
      </div>
      <p role="status">{note}</p>
    </>
  );
}

const PAGES = { Live, Providers, 'Token savers': Savers, 'Try it': Playground, Memory: Sessions, Usage, Connect, Settings };

function App() {
  const [signedIn, setSignedIn] = useState(false);
  const [draft, setDraft] = useState('');
  const [error, setError] = useState('');
  const [page, setPage] = useState(() => decodeURIComponent(location.hash.slice(1)) || 'Live');
  const signIn = useCallback(async (key) => {
    try {
      await call('/admin/combos', { key });
      adminKey = key; sessionStorage.setItem('bull-admin', key); setSignedIn(true);
    } catch (e) { setError(e.status === 401 ? 'That admin key was not accepted.' : e.message); }
  }, []);
  useEffect(() => { if (adminKey) signIn(adminKey); }, [signIn]);
  useEffect(() => {
    const follow = () => setPage(decodeURIComponent(location.hash.slice(1)) || 'Live');
    addEventListener('hashchange', follow);
    return () => removeEventListener('hashchange', follow);
  }, []);
  if (!signedIn) {
    return (
      <form className="gate panel" onSubmit={(e) => { e.preventDefault(); signIn(draft.trim()); }}>
        <div className="brand"><img className="logo big" src="/logo.svg" alt="" /><h1>Bull Proxy</h1></div>
        <p className="lede">Paste the admin key from <code>~/.bullproxy/admin.key</code>.</p>
        <label>Admin key<input type="password" value={draft} onChange={(e) => setDraft(e.target.value)} autoFocus required /></label>
        <Problem text={error} />
        <div className="actions"><button>Open dashboard</button></div>
      </form>
    );
  }
  const Page = PAGES[page] || Live;
  return (
    <div className="shell">
      <nav>
        <div className="brand"><img className="logo" src="/logo.svg" alt="" />Bull Proxy</div>
        {Object.keys(PAGES).map((p) => <button key={p} aria-current={p === page ? 'page' : undefined} onClick={() => { setPage(p); location.hash = encodeURIComponent(p); }}>{p}</button>)}
        <button className="out" onClick={() => { sessionStorage.removeItem('bull-admin'); adminKey = ''; setSignedIn(false); setDraft(''); }}>Sign out</button>
      </nav>
      <main><Page /></main>
    </div>
  );
}

createRoot(document.getElementById('root')).render(<App />);
