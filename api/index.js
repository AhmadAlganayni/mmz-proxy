import worker from "../lib/worker.js";

// Vercel Web-standard function. vercel.json rewrites every path here
// with ?__path=<original>, so MMZ keeps calling /health, /watchlist,
// /ratings, /resolve exactly as with the Cloudflare Worker.
export default {
  async fetch(request) {
    const url = new URL(request.url);
    const path = url.searchParams.get("__path");
    if (path !== null) {
      url.searchParams.delete("__path");
      url.pathname = "/" + path.replace(/^\/+/, "");
    }
    return worker.fetch(new Request(url, request), process.env, null);
  },
};
