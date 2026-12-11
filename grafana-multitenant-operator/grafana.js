const { encodePath } = require("http");

const MAIN_ORG_ID = 1;
const RETRY_MS = 5000;

const env = (name, value) => process.env[`GRAFANA_MULTI_TENANT_OPERATOR_${name}`] || value;

module.exports = function syncGrafana(op) {
  if (!env("HOST") || !env("ADMIN_PASSWORD")) {
    throw new Error("GRAFANA_MULTI_TENANT_OPERATOR_HOST and GRAFANA_MULTI_TENANT_OPERATOR_ADMIN_PASSWORD are required");
  }
  const port = env("PORT") ? `:${env("PORT")}` : "";
  const url = `${env("PROTOCOL", "http")}://${env("HOST")}${port}`;
  const auth = "Basic " + btoa(`${env("ADMIN_USERNAME", "admin")}:${env("ADMIN_PASSWORD")}`);
  const timeout = Number(env("TIMEOUT", "5")) * 1000;
  const tls = { rejectUnauthorized: env("VERIFY", "true") === "true" };

  async function grafana(method, path, body, orgId) {
    const headers = { authorization: auth, "content-type": "application/json" };
    if (orgId) headers["x-grafana-org-id"] = String(orgId);
    const res = await fetch(url + path, {
      method,
      headers,
      body: body && JSON.stringify(body),
      tls,
      signal: AbortSignal.timeout(timeout),
    });
    if (res.status === 404 || res.status === 409) return null;
    if (!res.ok) throw new Error(`${method} ${path}: HTTP ${res.status} ${await res.text()}`);
    return res.json();
  }

  const orgId = async (name) => (await grafana("GET", encodePath`/api/orgs/name/${name}`))?.id;
  const userId = async (login) => (await grafana("GET", encodePath`/api/users/lookup?loginOrEmail=${login}`))?.id;

  async function existing(kind, name, lookup) {
    const found = await lookup(name);
    if (!found) throw new Error(`${kind} ${name} does not exist yet`);
    return found;
  }

  const handlers = {
    GrafanaOrg: {
      key: (o) => o.name,
      apply: (o) => grafana("POST", "/api/orgs", { name: o.name }),
      async remove(o) {
        const id = await orgId(o.name);
        if (id) await grafana("DELETE", `/api/orgs/${id}`);
      },
    },

    GrafanaUser: {
      key: (u) => u.login,
      async apply(u) {
        const user = { name: u.login, login: u.login, email: u.email };
        const id = await userId(u.login);
        if (id) return grafana("PUT", `/api/users/${id}`, user);
        const password = env("USER_PASSWORD", "changemeplease");
        const created = await grafana("POST", "/api/admin/users", { ...user, password });
        await grafana("DELETE", `/api/orgs/${MAIN_ORG_ID}/users/${created.id}`);
      },
      async remove(u) {
        const id = await userId(u.login);
        if (id) await grafana("DELETE", `/api/admin/users/${id}`);
      },
    },

    GrafanaMember: {
      key: (m) => `${m.org}/${m.login}`,
      async apply(m) {
        await existing("user", m.login, userId);
        const org = await existing("organization", m.org, orgId);
        await grafana("POST", `/api/orgs/${org}/users`, { loginOrEmail: m.login, role: "Viewer" });
      },
      async remove(m) {
        const org = await orgId(m.org);
        const user = await userId(m.login);
        if (org && user) await grafana("DELETE", `/api/orgs/${org}/users/${user}`);
      },
    },

    GrafanaDatasource: {
      key: (d) => `${d.org}/${d.name}`,
      async apply(d) {
        const org = await existing("organization", d.org, orgId);
        const datasource = { ...JSON.parse(d.data), id: undefined, name: d.name };
        const old = await grafana("GET", encodePath`/api/datasources/name/${d.name}`, undefined, org);
        if (!old) return grafana("POST", "/api/datasources", datasource, org);
        const update = { ...datasource, uid: old.uid, version: old.version };
        await grafana("PUT", encodePath`/api/datasources/uid/${old.uid}`, update, org);
      },
      async remove(d) {
        const org = await orgId(d.org);
        if (org) await grafana("DELETE", encodePath`/api/datasources/name/${d.name}`, undefined, org);
      },
    },

    GrafanaDashboard: {
      key: (d) => `${d.org}/${d.uid}`,
      async apply(d) {
        const org = await existing("organization", d.org, orgId);
        const dashboard = { ...JSON.parse(d.data), id: null, uid: d.uid, title: d.title };
        await grafana("POST", "/api/dashboards/db", { dashboard, overwrite: true }, org);
      },
      async remove(d) {
        const org = await orgId(d.org);
        if (org) await grafana("DELETE", encodePath`/api/dashboards/uid/${d.uid}`, undefined, org);
      },
    },
  };

  const queue = new Map();
  let busy = false;

  function enqueue(id, job) {
    queue.set(id, job);
    if (!busy) work();
  }

  async function work() {
    busy = true;
    while (queue.size > 0) {
      const [id, job] = queue.entries().next().value;
      queue.delete(id);
      try {
        await job();
      } catch (err) {
        console.error(`${id}: ${err.message}, retrying in ${RETRY_MS / 1000}s`);
        setTimeout(() => enqueue(id, job), RETRY_MS);
      }
    }
    busy = false;
  }

  for (const [topic, { key, apply, remove }] of Object.entries(handlers)) {
    const wanted = new Map();

    async function sync(k) {
      const want = wanted.get(k);
      if (!want) return;
      if (want.count > 0) {
        await apply(want.doc);
        console.log(`${topic} ${k}: applied`);
        return;
      }
      await remove(want.doc);
      if (wanted.get(k) === want) wanted.delete(k);
      console.log(`${topic} ${k}: removed`);
    }

    op.subscribe(topic, (entries) => {
      for (const [doc, weight] of entries) {
        const old = wanted.get(key(doc)) || { count: 0, doc };
        wanted.set(key(doc), { count: old.count + weight, doc: weight > 0 ? doc : old.doc });
      }
      for (const k of new Set(entries.map(([doc]) => key(doc)))) enqueue(`${topic} ${k}`, () => sync(k));
    });
  }
};
