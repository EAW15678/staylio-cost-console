const METRICS_PATHS = new Set([
  '/metrics/summary', '/metrics/vendors', '/metrics/category', '/metrics/workflows',
  '/metrics/timeseries', '/metrics/builds', '/metrics/builds/averages',
  '/metrics/properties', '/metrics/properties/monthly', '/metrics/accounts',
  '/metrics/property-costs',
]);
const DETAIL_PATH = /^\/metrics\/(property|account)\/[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/i;
const RESPONSE_HEADERS = {
  'Content-Type': 'application/json',
  'Cache-Control': 'private, no-store',
  'X-Content-Type-Options': 'nosniff',
};

function error(status, detail) {
  return Response.json({ detail }, { status, headers: RESPONSE_HEADERS });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const staffHosts = (env.STAFF_HOSTS ?? env.STAFF_HOST ?? '').split(',').map(host => host.trim());
    if (url.protocol !== 'https:' || !staffHosts.includes(url.host)) {
      return error(404, 'Not found.');
    }
    if (!env.STAFF_ACCESS_AUD || ctx.access?.aud !== env.STAFF_ACCESS_AUD) {
      return error(403, 'Staff sign-in required.');
    }
    if (request.method !== 'GET') {
      return error(405, 'Method not allowed.');
    }
    if (!METRICS_PATHS.has(url.pathname) && !DETAIL_PATH.test(url.pathname)) {
      return error(404, 'Not found.');
    }
    const token = env.COST_CONSOLE_TOKEN?.trim();
    if (!token || !env.COST_CONSOLE_URL) {
      return error(503, 'Cost reporting is unavailable.');
    }

    try {
      const upstream = new URL(env.COST_CONSOLE_URL);
      if (upstream.protocol !== 'https:' || upstream.username || upstream.password) {
        return error(503, 'Cost reporting is unavailable.');
      }
      upstream.pathname = url.pathname;
      upstream.search = url.search;
      upstream.hash = '';
      const response = await fetch(upstream.toString(), {
        headers: { Accept: 'application/json', 'Cache-Control': 'no-store', Authorization: `Bearer ${token}` },
        redirect: 'manual',
      });
      if (response.status >= 300 && response.status < 400) {
        return error(502, 'Cost reporting is unavailable.');
      }
      return new Response(await response.text(), { status: response.status, headers: RESPONSE_HEADERS });
    } catch {
      return error(502, 'Cost reporting is unavailable.');
    }
  },
};
