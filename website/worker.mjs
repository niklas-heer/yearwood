// The binding can increment one counter, but has no read or database access.
const events = new Set([
  "view",
  "engage",
  "play",
  "complete",
  "compare",
  "copy",
  "github",
  "docs",
  "release",
]);

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const event = url.pathname.slice("/_events/".length);
    if (
      !url.pathname.startsWith("/_events/") ||
      !events.has(event) ||
      url.search
    )
      return new Response(null, { status: 404 });
    if (request.method !== "POST")
      return new Response(null, { status: 405, headers: { Allow: "POST" } });

    const headers = request.headers;
    if (
      url.origin !== "https://yearwood.nheer.io" ||
      headers.get("Origin") !== url.origin ||
      headers.get("Sec-Fetch-Site") !== "same-origin" ||
      headers.get("X-Site-Event") !== "1" ||
      headers.get("DNT") === "1" ||
      headers.get("Sec-GPC") === "1" ||
      (request.body !== null && headers.get("Content-Length") !== "0") ||
      /bot|crawler|spider|headless/i.test(headers.get("User-Agent") ?? "")
    )
      return new Response(null, { status: 204 });

    try {
      // workerd can supply an empty stream for a zero-length POST.
      if (request.body && (await request.arrayBuffer()).byteLength !== 0)
        return new Response(null, { status: 204 });
      // Cap bursts per event at the edge without a per-visitor key.
      const { success } = await env.EVENT_LIMIT.limit({ key: event });
      if (success && !(await env.COUNTERS.record(event)))
        return new Response(null, { status: 503 });
      return new Response(null, { status: 204 });
    } catch {
      return new Response(null, { status: 503 });
    }
  },
};
