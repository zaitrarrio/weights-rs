// Bench-only Worker: KV values behind a bearer secret. GET/PUT /k/<key>.
export default {
  async fetch(req, env) {
    const a = req.headers.get("authorization") || "";
    const want = "Bearer " + env.BENCH_TOKEN;
    if (a.length !== want.length || !crypto.subtle.timingSafeEqual(new TextEncoder().encode(a), new TextEncoder().encode(want)))
      return new Response("no", { status: 401 });
    const u = new URL(req.url);
    if (!u.pathname.startsWith("/k/")) return new Response("not found", { status: 404 });
    const key = decodeURIComponent(u.pathname.slice(3));
    if (req.method === "PUT") {
      const len = Number(req.headers.get("content-length") || 0);
      if (!len) return new Response("length required", { status: 411 });
      await env.KV.put(key, req.body);
      return new Response("ok");
    }
    if (req.method === "GET") {
      const v = await env.KV.get(key, { type: "stream", cacheTtl: 3600 });
      if (v === null) return new Response("missing", { status: 404 });
      return new Response(v, { headers: { "content-type": "application/octet-stream" } });
    }
    return new Response("method", { status: 405 });
  },
};
