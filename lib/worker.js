// MMZ Proxy (IMDb + all import adapters) — Cloudflare Worker (no secrets, public lists only)
// Endpoints:
//   GET /health
//   GET /watchlist?user=ur12345678|p.xxx  (or full IMDb profile/list URL;
//                                          p. profileId resolved to ur server-side)
//   GET /ratings?user=ur12345678|p.xxx    (userRatings root, verified live;
//                                          items carry userRating + ratedDate)
//   GET /resolve?user=p.xxx               -> {userId:"ur..."}
//   GET /list?id=ls123456789              (any public list)
// Response: { ok, source, user/list, total, items:[{imdbId,title,year,type,imdbRating,poster,genres,runtimeSec,userRating?}] }

const ALLOWED_ORIGINS = new Set([
  "https://ahmadalganayni.github.io",
  "http://localhost:8000",
  "http://127.0.0.1:8000",
]);
const GRAPHQL_URL = "https://api.graphql.imdb.com/";
const CACHE_TTL_SEC = 6 * 60 * 60; // 6 hours
const PAGE_SIZE = 250;
const MAX_ITEMS = 2500;
const RATE_LIMIT = 30; // requests per minute per IP (per isolate, best effort)
const rateBuckets = new Map();
/* 2026-12-28 audit root fixes (local, unpublished): one normalized
   type enum, bounded isolate caches, in-flight coalescing, honest
   partial/complete semantics. Raw IMDb titleType travels separately
   as titleType; tvMovie/short/video are films, never series;
   videoGame/other are never dressed as a screen series. */
export function normalizeTitleType(raw){
  const id=String(raw||"");
  if(id==="tvSeries"||id==="tvMiniSeries") return "series";
  if(["movie","tvMovie","tvSpecial","short","video"].includes(id)) return "movie";
  if(id==="tvEpisode"||id==="episode") return "episode";
  if(id==="videoGame") return "game";
  return id?"other":null;
}
const boundedSet=(map,key,value,max)=>{ if(map.has(key)) map.delete(key);
  map.set(key,value); while(map.size>max) map.delete(map.keys().next().value); };
const inflight=new Map();
function coalesce(key,fn){ const hit=inflight.get(key); if(hit) return hit;
  const run=(async()=>fn())(); inflight.set(key,run);
  const done=()=>{ if(inflight.get(key)===run) inflight.delete(key); };
  run.then(done,done); return run; }
/* v341 scalability: shared-cache + usage observability. Counters are
   per-isolate diagnostics only; account truth needs Cloudflare Analytics
   (optional read-only token in Worker secrets, never returned). */
export const WORKERS_FREE_LIMITS={requestsPerDay:100000,cpuMsPerRequest:10,subrequestsPerRequest:50,alertRatio:0.7};
const usageStats={startedAt:new Date().toISOString(),requests:0,cacheHits:0,cacheMisses:0,cachePuts:0,coalesced:0,byPath:{}};
let accountUsageCache={at:0,data:null};
export function usageAlert(requests,limit=WORKERS_FREE_LIMITS.requestsPerDay){
  const ratio=limit?requests/limit:0;
  return {requests,limit,ratio,alert:ratio>=WORKERS_FREE_LIMITS.alertRatio,
    level:ratio>=1?"exceeded":ratio>=0.9?"critical":ratio>=0.7?"warning":"ok"};
}
export function parseCloudflareUsage(payload,scriptName="mmz-proxy"){
  const rows=payload?.data?.viewer?.accounts?.[0]?.workersInvocationsAdaptive||[];
  let requests=0,errors=0,subrequests=0;
  for(const r of rows){ if(r?.dimensions?.scriptName&&r.dimensions.scriptName!==scriptName) continue;
    requests+=Number(r?.sum?.requests)||0; errors+=Number(r?.sum?.errors)||0;
    subrequests+=Number(r?.sum?.subrequests)||0; }
  return {...usageAlert(requests),errors,subrequests,scriptName,scope:"account-today-utc"};
}
async function accountUsage(env){
  if(!env?.CF_ACCOUNT_ID||!env?.CF_API_TOKEN)
    return {configured:false,needs:["CF_ACCOUNT_ID","CF_API_TOKEN (Account Analytics: Read)"],
      limits:WORKERS_FREE_LIMITS};
  if(accountUsageCache.data&&Date.now()-accountUsageCache.at<5*60e3)
    return accountUsageCache.data;
  const now=new Date(), start=new Date(Date.UTC(now.getUTCFullYear(),now.getUTCMonth(),now.getUTCDate()));
  const scriptName=env.MMZ_WORKER_NAME||"mmz-proxy";
  try{
    const query=`query($accountTag:string,$start:string,$end:string,$scriptName:string){viewer{accounts(filter:{accountTag:$accountTag}){workersInvocationsAdaptive(limit:100,filter:{scriptName:$scriptName,datetime_geq:$start,datetime_leq:$end}){sum{requests errors subrequests} dimensions{scriptName}}}}}`;
    const res=await fetchTimeout("https://api.cloudflare.com/client/v4/graphql",{method:"POST",
      headers:{Authorization:`Bearer ${env.CF_API_TOKEN}`,"Content-Type":"application/json"},
      body:JSON.stringify({query,variables:{accountTag:env.CF_ACCOUNT_ID,
        start:start.toISOString(),end:now.toISOString(),scriptName}})},8000);
    const payload=await res.json().catch(()=>null);
    if(!res.ok||payload?.errors?.length) throw new Error("analytics HTTP "+res.status);
    const data={configured:true,...parseCloudflareUsage(payload,scriptName),
      checkedAt:now.toISOString(),limits:WORKERS_FREE_LIMITS};
    accountUsageCache={at:Date.now(),data}; return data;
  }catch(e){ return {configured:true,error:String(e?.message||e),limits:WORKERS_FREE_LIMITS}; }
}
async function mapLimit(items,limit,fn){ const out=new Array(items.length); let next=0;
  const worker=async()=>{ while(next<items.length){ const i=next++; out[i]=await fn(items[i],i); } };
  await Promise.all(Array.from({length:Math.min(limit,items.length)},worker)); return out; }
const completeness=(failedSources,hasContent=true)=>({
  complete:!failedSources.length&&hasContent,
  partial:!!failedSources.length||!hasContent,
  failedSources:[...failedSources]});

const TITLE_FIELDS = `
  id
  titleText { text }
  originalTitleText { text }
  akas(first:30) { edges { node { text country { id } language { id } } } }
  releaseYear { year }
  titleType { id text }
  ratingsSummary { aggregateRating voteCount }
  primaryImage { url }
  runtime { seconds }
  titleGenres { genres { genre { text } } }
  countriesOfOrigin { countries { id text } }
  spokenLanguages { spokenLanguages { id text } }
  releaseDate { day month year }
  productionStatus { currentProductionStage { text } }
`;

const WATCHLIST_QUERY = `
query WatchlistItems($user: ID!, $first: Int!, $after: String) {
  predefinedList(classType: WATCH_LIST, userId: $user) {
    id
    titleListItemSearch(first: $first, after: $after) {
      total
      pageInfo { hasNextPage endCursor }
      edges { title { ${TITLE_FIELDS} } }
    }
  }
}`;

/* v98: IMDb watched check-ins — titles marked watched on IMDb
   itself (not rated, not watchlisted). ListClassId CHECK_INS was
   noted in the v53 ratings research; same shape as WATCH_LIST. */
const CHECKINS_QUERY = `
query CheckInsItems($user: ID!, $first: Int!, $after: String) {
  predefinedList(classType: CHECK_INS, userId: $user) {
    id
    titleListItemSearch(first: $first, after: $after) {
      total
      pageInfo { hasNextPage endCursor }
      edges { title { ${TITLE_FIELDS} } }
    }
  }
}`;

const LIST_QUERY = `
query ListItems($id: ID!, $first: Int!, $after: String) {
  list(id: $id) {
    id
    titleListItemSearch(first: $first, after: $after) {
      total
      pageInfo { hasNextPage endCursor }
      edges { title { ${TITLE_FIELDS} } }
    }
  }
}`;

// Ratings root verified live 2026-12-22 (p.colneedham -> ur1000000,
// total 17362): userRatings(first,userId,sort) edges{node{title
// userRating{value date}}}. predefinedList classType has no RATINGS
// value (ListClassId: WATCH_LIST, CHECK_INS, ...).
const RATINGS_QUERY = `
query UserRatings($user: ID!, $first: Int!, $after: String) {
  userRatings(first: $first, userId: $user, sort: { by: MOST_RECENT, order: DESC }, after: $after) {
    total
    pageInfo { hasNextPage endCursor }
    edges { node { title { ${TITLE_FIELDS} } userRating { value date } } }
  }
}`;

function corsHeaders(request) {
  const origin = request.headers.get("Origin") || "";
  const allowed = ALLOWED_ORIGINS.has(origin) ? origin : "https://ahmadalganayni.github.io";
  return {
    "Access-Control-Allow-Origin": allowed,
    "Access-Control-Allow-Methods": "GET, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Access-Control-Max-Age": "86400",
    Vary: "Origin",
  };
}

function json(request, body, status = 200, extra = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", ...corsHeaders(request), ...extra },
  });
}

function rateLimited(request, limit = RATE_LIMIT, scope = "import") {
  /* v159: on Vercel there is no CF-Connecting-IP, so EVERY user
     shared one "unknown" 30/min bucket and background bursts
     starved user-tapped reads (/where Severance 429). Bucket by
     the real client IP from x-forwarded-for there. */
  const ip = request.headers.get("CF-Connecting-IP")
    || (request.headers.get("x-forwarded-for") || "").split(",")[0].trim()
    || request.headers.get("x-real-ip") || "unknown";
  const now = Date.now(), key = scope + "|" + ip;
  const bucket = (rateBuckets.get(key) || []).filter((t) => now - t < 60_000);
  bucket.push(now);
  boundedSet(rateBuckets, key, bucket, 5000);
  return bucket.length > limit;
}

// Accept: ur12345678 | p.abc123 | ls123456789 | full imdb.com URL containing them.
export function parseImdbId(raw) {
  const s = String(raw || "").trim();
  const ur = s.match(/\bur\d+\b/i);
  if (ur) return { kind: "user", id: ur[0].toLowerCase() };
  const ls = s.match(/\bls\d+\b/i);
  if (ls) return { kind: "list", id: ls[0].toLowerCase() };
  const p = s.match(/\bp\.[a-z0-9_-]+\b/i);
  if (p) return { kind: "profile", id: p[0] };
  return null;
}

/* 2026-12-25 country/language are SEPARATE facts, generally:
   production countries (all co-producers, IMDb order) vs spoken
   languages. AKA country/language is only where a title variant
   is used — a US film with a Turkish AKA is not Turkish, and a
   DE/FR/TR co-production in Turkish (Yellow Letters) must read
   exactly that everywhere, detail and filters alike. */
export function originOf(t){
  const countries=(t?.countriesOfOrigin?.countries||[]).filter(c=>c?.id);
  const languages=(t?.spokenLanguages?.spokenLanguages||[]).filter(c=>c?.id);
  return { countries:[...new Set(countries.map(c=>c.id))],
    countryNames:countries.map(c=>c.text||c.id),
    languages:[...new Set(languages.map(c=>c.id))],
    languageNames:languages.map(c=>c.text||c.id) };
}

/* v355 title-display root (Ahmad 2026-12-29, Final Fantasy +
   Peanuts): IMDb titleText is a LOCALIZED display string (EG query
   -> romanized Japanese; regional query -> Snoopy and Charlie
   Brown), originalTitleText is the work's own title, and akas mix
   verified English display titles with regional/edition variants.
   One ranking for every title-producing path:
   1. Arabic work -> Arabic title stays primary, English secondary.
   2. Original spoken language English -> original title wins; a
      regional English AKA never renames it (Peanuts).
   3. Non-English original -> best verified English AKA wins
      (US > worldwide > GB > other English), edition variants
      (Complete/Director's Cut/Extended/...) rejected unless the
      work itself is that edition.
   4. No language evidence -> an English AKA equal to titleText is
      the display title; otherwise the best English AKA; an
      already-displayed title is never renamed by a weaker AKA.
   Original + every AKA stay as identity/search secondary names. */
const _titleNorm=s=>String(s||"").toLowerCase().normalize("NFKD")
  .replace(/[\u0300-\u036f\u064b-\u0652]/g,"").replace(/[^\p{L}\p{N}]+/gu," ").trim();
const _TITLE_VARIANT=/\b(complete|director'?s cut|extended(?: cut| edition)?|uncut|unrated|remastered|anniversary edition|special edition|final cut|redux|collector'?s edition|ultimate edition|theatrical cut)\b/i;
export function titleEvidenceOf(t){
  const titleText=String(t?.titleText?.text||"").trim()||null;
  const original=String(t?.originalTitleText?.text||"").trim()||null;
  const languages=(t?.spokenLanguages?.spokenLanguages||[]).map(x=>x?.id).filter(Boolean);
  const akas=(t?.akas?.edges||[]).map(e=>e?.node).filter(a=>a?.text)
    .map(a=>({text:String(a.text).trim(),country:a.country?.id||null,language:a.language?.id||null}))
    .filter(a=>a.text);
  const latin=x=>/^[\p{Script=Latin}\p{N}\s'’:.\\-–—&!?,()]+$/u.test(String(x||""));
  const arabic=x=>/[\u0600-\u06FF]/.test(String(x||""));
  const variantOk=x=>!_TITLE_VARIANT.test(x)
    ||_titleNorm(x)===_titleNorm(original)||_titleNorm(x)===_titleNorm(titleText);
  const score=a=>{
    if(!latin(a.text)||!variantOk(a.text)) return -1;
    let v=-1;
    if(a.language==="en") v=a.country==="US"?100:a.country==="XWW"?95:a.country==="GB"?80
      :["CA","AU","NZ","IE"].includes(a.country)?70:60;
    else if(!a.language) v=a.country==="US"?50:a.country==="XWW"?48:a.country==="GB"?40:-1;
    if(v<0) return -1;
    if(_titleNorm(a.text)===_titleNorm(titleText)) v+=15;
    if(_titleNorm(a.text)===_titleNorm(original)) v+=10;
    return v;
  };
  const ranked=akas.map(a=>({...a,score:score(a)})).filter(a=>a.score>=0)
    .sort((a,b)=>b.score-a.score||a.text.length-b.text.length);
  const english=ranked[0]?.text||null;
  let title=null;
  if(arabic(original)||arabic(titleText)||languages[0]==="ar")
    title=[titleText,original].find(arabic)||titleText||original;
  else if(languages[0]==="en"&&original&&latin(original)) title=original;
  else if(languages.length&&languages[0]!=="en") title=english||titleText||original;
  else if(english&&_titleNorm(english)===_titleNorm(titleText)) title=titleText;
  else if(original&&titleText&&_titleNorm(original)===_titleNorm(titleText)) title=english||original;
  else title=english||titleText||original;
  const akaTitles=[...new Set([titleText,original,...akas.map(a=>a.text)]
    .filter(x=>x&&_titleNorm(x)!==_titleNorm(title)))];
  return {title:title||"",originalTitle:original&&_titleNorm(original)!==_titleNorm(title)?original:null,
    englishTitle:english||(languages[0]==="en"&&title&&latin(title)?title:null),
    akaTitles};
}

export function mapTitle(t, extra = {}) {
  if (!t || !t.id) return null;
  return {
    imdbId: t.id,
    ...titleEvidenceOf(t),
    year: t.releaseYear?.year ?? null,
    productionYear: t.releaseYear?.year ?? null,
    releaseYear: t.releaseDate?.year ?? t.releaseYear?.year ?? null,
    type: normalizeTitleType(t.titleType?.id),
    titleType: t.titleType?.id || null,
    imdbRating: t.ratingsSummary?.aggregateRating ?? null,
    votes: t.ratingsSummary?.voteCount ?? null,
    poster: t.primaryImage?.url || null,
    runtimeSec: t.runtime?.seconds ?? null,
    genres: (t.titleGenres?.genres || []).map((g) => g?.genre?.text).filter(Boolean),
    ...originOf(t),
    releaseDate: t.releaseDate?.year && t.releaseDate?.month && t.releaseDate?.day
      ? `${t.releaseDate.year}-${String(t.releaseDate.month).padStart(2, "0")}-${String(t.releaseDate.day).padStart(2, "0")}` : null,
    stage: stageOf(t),
    ...extra,
  };
}

/* v109: no upstream may hang a request forever (poster endpoint
   could stall past the client timeout and read as poster:null). */
const fetchTimeout=async(url,opts={},ms=8000)=>{
  const c=new AbortController(); const t=setTimeout(()=>c.abort(),ms);
  try{
    const res=await fetch(url,{...opts,signal:c.signal});
    /* The deadline covers the BODY, not just headers: a slow-drip
       body used to hang past every caller timeout. Body readers
       clear the timer when they settle; unread bodies abort. */
    for(const m of ["text","json","arrayBuffer","blob"]){
      const orig=res[m]?.bind(res); if(!orig) continue;
      try{ Object.defineProperty(res,m,{configurable:true,
        value:async()=>{ try{ return await orig(); } finally{ clearTimeout(t); } }}); }
      catch{ /* exotic Response: headers-only bound */ }
    }
    return res;
  }catch(e){ clearTimeout(t); throw e; }
};
async function graphql(query, variables, country = "EG", timeoutMs = 8000) {
  const res = await fetchTimeout(GRAPHQL_URL, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-imdb-client-name": "imdb-web-next-localized",
      "x-imdb-user-country": country,
      "x-imdb-user-language": "en-US",
      "User-Agent": "Mozilla/5.0 (compatible; MMZ personal proxy)",
    },
    body: JSON.stringify({ query, variables }),
  }, timeoutMs);
  const text = await res.text();
  let data;
  try { data = JSON.parse(text); } catch { throw new Error(`IMDb رد غير مفهوم (HTTP ${res.status})`); }
  if (data.errors?.length) {
    const msg = data.errors.map((e) => e.message || "").join("; ");
    if (/forbidden|private|not authorized/i.test(msg)) throw new Error("القائمة خاصة أو IMDb رفض الوصول — اجعلها عامة ثم أعد المحاولة");
    throw new Error(`IMDb: ${msg.slice(0, 200)}`);
  }
  if (!res.ok) throw new Error(`IMDb HTTP ${res.status}`);
  return data.data;
}

/* IMDb's new profile links carry p.xxx (profileId), which
   predefinedList rejects as userId. Resolve server-side via
   GraphQL userProfile — verified live 2026-12-22:
   p.colneedham -> ur1000000. Profile HTML itself is WAF 202. */
export async function resolveProfileId(profileId) {
  let data;
  try {
    data = await graphql(
      "query ResolveProfile($id: ID!) { userProfile(input: { profileId: $id }) { userId } }",
      { id: profileId });
  } catch { data = null; }
  const userId = data?.userProfile?.userId;
  if (!/^ur\d+$/i.test(userId || ""))
    throw new Error("تعذّر تحويل رابط ملف IMDb (p.) إلى معرّف ur — تأكد أن الرابط كامل ومن ملفك العام، أو استخدم CSV");
  return userId.toLowerCase();
}
async function resolveUserId(parsed) {
  return parsed.kind === "profile" ? resolveProfileId(parsed.id) : parsed.id;
}
/* v69 username-only: IMDb GraphQL has NO user search (verified live
   2026-12-22: userProfile input has no username field; mainSearch types
   are TITLE/NAME/KEYWORD/COMPANY only; p.17mxd unresolvable). Best
   effort: vanity profileIds are p.<username> for some accounts
   (p.colneedham), so try that; else honest error asking profile link. */
export async function resolveUsername(username){
  const clean=String(username||"").trim().replace(/^@+/,"").replace(/[^a-z0-9._-]/gi,"");
  if(!clean) throw Object.assign(new Error("أرسل اسم مستخدم IMDb"),{status:400});
  const parsed=parseImdbId(clean);
  if(parsed&&(parsed.kind==="user"||parsed.kind==="profile"))
    return {username:clean,profileId:parsed.id,userId:await resolveUserId(parsed)};
  try{
    const data=await graphql("query ResolveVanity($id: ID!) { userProfile(input: { profileId: $id }) { userId profileId username { text } } }",{id:"p."+clean.toLowerCase()});
    const prof=data?.userProfile;
    if(prof?.userId) return {username:clean,profileId:prof.profileId||("p."+clean.toLowerCase()),userId:prof.userId.toLowerCase(),displayName:prof.username?.text||null};
  }catch{}
  throw Object.assign(new Error(`IMDb لا يبحث باسم المستخدم «${clean}» وحده — الصق رابط ملفه (فيه p. أو ur) مرة واحدة`),{status:404,needsProfileLink:true});
}

async function fetchAllPages(query, root, vars) {
  const items = [];
  let after = null;
  let total = null;
  for (let page = 0; page < 20 && items.length < MAX_ITEMS; page++) {
    const data = await graphql(query, { ...vars, first: PAGE_SIZE, after }, "US", 12000);
    const conn = data?.[root]?.titleListItemSearch;
    if (!conn) throw new Error("لم يُعثر على قائمة عامة لهذا الحساب");
    total = conn.total ?? total;
    for (const edge of conn.edges || []) {
      const mapped = mapTitle(edge.title || edge.node?.listItem || edge.node);
      if (mapped) items.push(mapped);
    }
    if (!conn.pageInfo?.hasNextPage || !conn.pageInfo?.endCursor) { after = null; break; }
    after = conn.pageInfo.endCursor;
  }
  const hasNext = !!after || (items.length >= MAX_ITEMS && (total == null || total > items.length));
  return { total: total ?? items.length, returned: items.length,
    truncated: (total != null && items.length < total) || hasNext,
    complete: !(total != null && items.length < total) && !hasNext, items };
}

async function fetchRatingsPages(userId) {
  const items = [];
  let after = null, total = null;
  for (let page = 0; page < 20 && items.length < MAX_ITEMS; page++) {
    const data = await graphql(RATINGS_QUERY, { user: userId, first: PAGE_SIZE, after }, "US", 12000);
    const conn = data?.userRatings;
    if (!conn) throw new Error("لم يُعثر على تقييمات عامة لهذا الحساب — اجعل تقييماتك عامة أو استخدم CSV");
    total = conn.total ?? total;
    for (const edge of conn.edges || []) {
      const n = edge.node || {};
      const mapped = mapTitle(n.title, {
        userRating: n.userRating?.value ?? null,
        ratedDate: n.userRating?.date || null,
      });
      if (mapped) items.push(mapped);
    }
    if (!conn.pageInfo?.hasNextPage || !conn.pageInfo?.endCursor) { after = null; break; }
    after = conn.pageInfo.endCursor;
  }
  const truncated = (total != null && items.length < total) || !!after;
  return { total: total ?? items.length, returned: items.length,
    truncated, complete: !truncated, items };
}

async function handleList(request, url, ctx) {
  /* Import/account responses are private: never shared-cache them. */

  const path = url.pathname.replace(/\/+$/, "") || "/";
  let result;
  if (path === "/resolve-user") {
    result = { ok: true, source: "imdb-resolve-user", ...(await resolveUsername(url.searchParams.get("username") || url.searchParams.get("user"))) };
  } else if (path === "/resolve") {
    const parsed = parseImdbId(url.searchParams.get("user") || url.searchParams.get("url"));
    if (!parsed || parsed.kind === "list")
      return json(request, { ok: false, error: "أرسل رابط ملف IMDb (ur أو p.)" }, 400);
    result = { ok: true, source: "imdb-resolve", profileId: parsed.id, userId: await resolveUserId(parsed) };
  } else if (path === "/watchlist" || path === "/ratings" || path === "/watched") {
    const parsed = parseImdbId(url.searchParams.get("user") || url.searchParams.get("url"));
    if (!parsed || (parsed.kind !== "user" && parsed.kind !== "profile")) {
      return json(request, { ok: false, error: "أرسل رابط ملف IMDb الكامل (فيه ur أو p.) — اسم المستخدم وحده لا يكفي", example: "/watchlist?user=https://www.imdb.com/user/p.xxxxx/" }, 400);
    }
    const userId = await resolveUserId(parsed);
    const resolvedFrom = parsed.kind === "profile" ? parsed.id : undefined;
    if (path === "/watchlist") {
      result = { ok: true, source: "imdb-watchlist", user: userId, ...(resolvedFrom ? { resolvedFrom } : {}), ...(await fetchAllPages(WATCHLIST_QUERY, "predefinedList", { user: userId })) };
    } else if (path === "/watched") {
      result = { ok: true, source: "imdb-checkins", user: userId, ...(resolvedFrom ? { resolvedFrom } : {}), ...(await fetchAllPages(CHECKINS_QUERY, "predefinedList", { user: userId })) };
    } else {
      try {
        result = { ok: true, source: "imdb-ratings", user: userId, ...(resolvedFrom ? { resolvedFrom } : {}), ...(await fetchRatingsPages(userId)) };
      } catch (e) {
        throw new Error(`تعذّر جلب التقييمات آليًا (${e?.message || "غير متاح"}) — اجعل تقييماتك عامة أو استخدم تصدير CSV من IMDb`);
      }
    }
  } else if (path === "/list") {
    const parsed = parseImdbId(url.searchParams.get("id") || url.searchParams.get("url"));
    if (!parsed || parsed.kind !== "list") return json(request, { ok: false, error: "أرسل معرّف ls أو رابط القائمة", example: "/list?id=ls123456789" }, 400);
    result = { ok: true, source: "imdb-list", list: parsed.id, ...(await fetchAllPages(LIST_QUERY, "list", { id: parsed.id })) };
  } else {
    return json(request, { ok: false, error: "مسار غير معروف", endpoints: ["/health", "/resolve?user=p.…", "/resolve-user?username=", "/watchlist?user=ur…|p.…", "/ratings?user=ur…|p.…", "/watched?user=ur…|p.…", "/list?id=ls…"] }, 404);
  }

  return json(request, result, 200, { "Cache-Control": "private, no-store" });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: corsHeaders(request) });
    if (request.method !== "GET") return json(request, { ok: false, error: "GET فقط" }, 405);
    if (url.pathname === "/" || url.pathname === "/health") {
      return json(request, { ok: true, service: "mmz-proxy",
        usage:{isolate:{...usageStats},account:await accountUsage(env)},
        endpoints: ["/resolve?user=p.…", "/resolve-user?username=", "/watchlist?user=ur…|p.…", "/ratings?user=ur…|p.…", "/watched?user=ur…|p.…", "/list?id=ls…", ...ADAPTER_PATHS],
        adapters: { imdb: true, letterboxd: true, rottentomatoes: true, metacritic: true,
          trakt: !!env?.TRAKT_CLIENT_ID, tmdb: !!env?.TMDB_API_KEY, anilist: true, mal: !!env?.MAL_CLIENT_ID } });
    }
    /* v127/v159: cacheable reads must not starve behind ratings/
       poster bursts — Ozu person page, then Severance /where, died
       on this 429. Imports/account reads stay limited. */
    /* Expensive fan-out endpoints get their own generous-but-bounded
       per-IP bucket (normal app bursts pass, abuse does not);
       refresh=1 bypasses isolate caches so it is tighter. */
    const expensive=["/person","/title-info","/episodes","/where","/poster","/trailer","/search","/ratings-lookup","/ratings-batch","/news-article","/translate","/genre","/reviews","/related","/cards","/detail"];
    const cachedReads=["/releases","/news","/trending","/awards","/boxoffice","/onthisday"];
    if(url.searchParams.get("refresh")==="1"&&rateLimited(request,30,"refresh"))
      return json(request,{ok:false,error:"طلبات كثيرة — انتظر دقيقة"},429);
    if(expensive.includes(url.pathname)&&rateLimited(request,300,"expensive"))
      return json(request,{ok:false,error:"طلبات كثيرة — انتظر دقيقة"},429);
    if(cachedReads.includes(url.pathname)&&rateLimited(request,180,"cached"))
      return json(request,{ok:false,error:"طلبات كثيرة — انتظر دقيقة"},429);
    if(url.pathname==="/poster-img"&&rateLimited(request,900,"poster-img"))
      return json(request,{ok:false,error:"طلبات كثيرة — انتظر دقيقة"},429);
    if(!expensive.includes(url.pathname)&&!cachedReads.includes(url.pathname)
      &&url.pathname!=="/poster-img"&&rateLimited(request)) return json(request, { ok: false, error: "طلبات كثيرة — انتظر دقيقة" }, 429);
    if (url.pathname === "/poster-img") return posterImgLookup(request, url);
    const adapterRes = await handleAdapter(request, url, env, ctx);
    if (adapterRes) return adapterRes;
    try {
      return await handleList(request, url, ctx);
    } catch (e) {
      return json(request, { ok: false, error: String(e?.message || e) }, 502);
    }
  },
};

/* ===== v45 adapters: every site that can honestly be proxied =====
   Unified response {ok,source,total,items:[{title,year,type,ext,poster,genres}]}.
   Secrets (TMDB_API_KEY / TRAKT_CLIENT_ID) live ONLY in Worker env —
   never in the static site, never returned. Missing secret = honest
   501 with the exact variable name to set. Streaming platforms publish
   no public list/export, so they deliberately have no endpoint. */
const UA = "Mozilla/5.0 (compatible; MMZ personal proxy)";
const _sourcePageCache=new Map(), _sourcePageInflight=new Map();
async function fetchText(url, headers = {}) {
  /* v356: poster decision and LB rating read the SAME film page.
     Coalesce/cache that page briefly in-isolate so separate lanes
     do not spend duplicate subrequests or block each other. */
  const pageKey=/^https:\/\/letterboxd\.com\/film\/[a-z0-9-]+\/$/i.test(String(url))?String(url):null;
  if(pageKey){
    const hit=_sourcePageCache.get(pageKey);
    if(hit&&Date.now()-hit.at<10*60e3) return hit.text;
    if(_sourcePageInflight.has(pageKey)) return _sourcePageInflight.get(pageKey);
    const job=fetchTextUncached(url,headers).then(text=>{
      boundedSet(_sourcePageCache,pageKey,{at:Date.now(),text},300); return text;
    }).finally(()=>_sourcePageInflight.delete(pageKey));
    _sourcePageInflight.set(pageKey,job); return job;
  }
  return fetchTextUncached(url,headers);
}
async function fetchTextUncached(url, headers = {}) {
  const res = await fetchTimeout(url, { headers: { "User-Agent": UA, Accept: "text/html,application/json", ...headers } });
  if (Number(res.headers.get("content-length")) > 12_000_000) throw new Error("رد المصدر أكبر من الحد المسموح");
  const text = await res.text();
  if (text.length > 12_000_000) throw new Error("رد المصدر أكبر من الحد المسموح");
  if (!res.ok) throw new Error(`HTTP ${res.status} من ${new URL(url).hostname}`);
  if (/just a moment|attention required|captcha|are you a robot/i.test(text.slice(0, 4000)))
    throw new Error("حظر الموقع الجلب الآلي هذه المرة — أعد المحاولة لاحقًا أو استخدم CSV");
  return text;
}
/* 2026-12-25 entities root: repeated (double-encoded),
   case-insensitive, decimal + hex numeric, common named —
   &QUOT;, &#x22;, &amp;quot;, &hellip; etc. must never reach
   the client as literal text. Client decodes again for cache. */
const NAMED_ENTITIES={quot:'"',amp:"&",lt:"<",gt:">",apos:"'",nbsp:" ",hellip:"…",mdash:"—",ndash:"–",lsquo:"‘",rsquo:"’",ldquo:"“",rdquo:"”",laquo:"«",raquo:"»",copy:"©",reg:"®",trade:"™",deg:"°",middot:"·",bull:"•",eacute:"é",egrave:"è",agrave:"à",ccedil:"ç",ntilde:"ñ",ouml:"ö",uuml:"ü",auml:"ä",szlig:"ß",times:"×",divide:"÷",plusmn:"±",euro:"€",pound:"£",yen:"¥",cent:"¢"};
export function decodeEntities(s, keepTags=false) {
  let t=String(s||"");
  for(let i=0;i<4&&t.includes("&");i++){
    const next=t
      .replace(/&#x([0-9a-f]+);?/gi,(m,h)=>{const c=parseInt(h,16);return c>31&&c<0x110000?String.fromCodePoint(c):m;})
      .replace(/&#(\d+);?/g,(m,n)=>{const c=Number(n);return c>31&&c<0x110000?String.fromCodePoint(c):m;})
      .replace(/&([a-z][a-z0-9]+);/gi,(m,n)=>NAMED_ENTITIES[n]??NAMED_ENTITIES[n.toLowerCase()]??m)
      .replace(/&(quot|amp|lt|gt|apos|nbsp)(?![a-z0-9;])/gi,(m,n)=>NAMED_ENTITIES[n.toLowerCase()]);
    if(next===t) break; t=next;
  }
  return keepTags?t:t.replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
}

export function parseLetterboxdHtml(html) {
  const out = [], seen = new Set();
  const re = /<[^>]+data-film-slug="([^"]+)"[^>]*>/gi; let m;
  while ((m = re.exec(html))) {
    const tag = m[0], slug = m[1];
    let name = tag.match(/data-film-name="([^"]+)"/i)?.[1] || tag.match(/data-film-title="([^"]+)"/i)?.[1];
    const year = tag.match(/data-film-(?:release-)?year="(\d{4})"/i)?.[1];
    if (!name) name = html.slice(m.index, m.index + 900).match(/<img[^>]+alt="([^"]+)"/i)?.[1];
    if (!name) continue;
    name = decodeEntities(name);
    const y = name.match(/^(.*?)\s*\((\d{4})\)\s*$/);
    const title = y ? y[1] : name, yr = year ? +year : y ? +y[2] : null;
    const k = slug; if (seen.has(k)) continue; seen.add(k);
    out.push({ title, year: yr, type: "movie", ext: { letterboxd: slug } });
  }
  return out;
}
export function parseRtHtml(html) {
  const out = [], seen = new Set();
  const re = /href="\/(m|tv)\/([a-z0-9_]+)"[^>]*>([\s\S]{0,500}?)<\/a>([\s\S]{0,180}?)(?=<a\s|$)/gi; let m;
  while ((m = re.exec(html))) {
    const inner = m[3];
    let title = inner.match(/alt="([^"]+)"/i)?.[1] || decodeEntities(inner);
    title = decodeEntities(title);
    if (!title || title.length < 2 || /^(watchlist|movies|tv shows)$/i.test(title)) continue;
    const year = (inner + " " + m[4]).match(/\b(19|20)\d{2}\b/)?.[0];
    const k = m[1] + "/" + m[2]; if (seen.has(k)) continue; seen.add(k);
    out.push({ title, year: year ? +year : null, type: m[1] === "tv" ? "series" : "movie", ext: { rottentomatoes: k } });
  }
  return out;
}
async function letterboxdAdapter(user, kind) {
  const clean = String(user || "").replace(/[^a-z0-9_-]/gi, "");
  if (!clean) throw Object.assign(new Error("أرسل اسم مستخدم Letterboxd"), { status: 400 });
  const items = [], seen = new Set();
  let lastPageHadFresh = false, pagesRead = 0;
  for (let page = 1; page <= 12; page++) { pagesRead = page;
    const section = kind === "watched" ? "films" : "watchlist";
    const url = page === 1 ? `https://letterboxd.com/${clean}/${section}/` : `https://letterboxd.com/${clean}/${section}/page/${page}/`;
    let html;
    try { html = await fetchText(url); } catch (e) { if (page === 1) throw e; break; }
    const fresh = parseLetterboxdHtml(html).filter(x => !seen.has(x.ext.letterboxd) && seen.add(x.ext.letterboxd));
    lastPageHadFresh = fresh.length > 0;
    if (!fresh.length) break;
    items.push(...fresh);
  }
  if (!items.length) throw new Error("لم يُعثر على عناوين — القائمة خاصة أو فارغة");
  const truncated = items.length > 0 && lastPageHadFresh && pagesRead >= 12;
  return { ok: true, source: kind === "watched" ? "letterboxd-watched" : "letterboxd-watchlist", user: clean,
    total: truncated ? null : items.length, returned: items.length, truncated, complete: !truncated, items };
}
async function rtAdapter(rawUrl) {
  let u; try { u = new URL(rawUrl); } catch { throw Object.assign(new Error("أرسل رابط قائمة Rotten Tomatoes العام"), { status: 400 }); }
  if (!/(^|\.)rottentomatoes\.com$/i.test(u.hostname))
    throw Object.assign(new Error("الرابط يجب أن يكون من rottentomatoes.com"), { status: 400 });
  const items = parseRtHtml(await fetchText(u.toString()));
  if (!items.length) throw new Error("لم يُعثر على عناوين في هذا الرابط — تأكد أنه رابط قائمة عامة");
  return { ok: true, source: "rottentomatoes-list", total: items.length, returned: items.length, truncated: false, complete: false, partial: true, failedSources: [], items };
}
async function traktAdapter(user, env) {
  if (!env?.TRAKT_CLIENT_ID)
    throw Object.assign(new Error("Trakt يحتاج مفتاحًا: ضع TRAKT_CLIENT_ID في متغيرات الـWorker السرية ثم أعد النشر"), { status: 501, needs: "TRAKT_CLIENT_ID" });
  const clean = String(user || "").replace(/[^a-z0-9_-]/gi, "");
  if (!clean) throw Object.assign(new Error("أرسل اسم مستخدم Trakt العام"), { status: 400 });
  const headers = { "Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": env.TRAKT_CLIENT_ID };
  const items = [];
  for (const [kind, type] of [["movies", "movie"], ["shows", "series"]]) {
    const text = await fetchText(`https://api.trakt.tv/users/${clean}/watchlist/${kind}`, headers);
    for (const row of JSON.parse(text)) {
      const t = row.movie || row.show; if (!t?.title) continue;
      items.push({ title: t.title, year: t.year || null, type,
        ext: { ...(t.ids?.imdb ? { imdb: t.ids.imdb } : {}), ...(t.ids?.tmdb ? { tmdb: t.ids.tmdb } : {}), trakt: t.ids?.slug || null } });
    }
  }
  if (!items.length) throw new Error("قائمة Trakt فارغة أو خاصة");
  return { ok: true, source: "trakt-watchlist", user: clean, total: items.length, returned: items.length, truncated: false, complete: true, items };
}
async function tmdbAdapter(listId, env) {
  if (!env?.TMDB_API_KEY)
    throw Object.assign(new Error("TMDB يحتاج مفتاحًا: ضع TMDB_API_KEY في متغيرات الـWorker السرية ثم أعد النشر"), { status: 501, needs: "TMDB_API_KEY" });
  const id = String(listId || "").match(/\d+/)?.[0];
  if (!id) throw Object.assign(new Error("أرسل رقم/رابط قائمة TMDB عامة"), { status: 400 });
  const items = []; let totalResults = null, totalPages = 1;
  for (let page = 1; page <= 20; page++) {
    const j = await tmdbJson(`/list/${id}?page=${page}`, env); totalResults = j.total_results ?? totalResults; totalPages = j.total_pages || totalPages;
    for (const t of j.items || []) {
      const title = t.title || t.name; if (!title) continue;
      items.push({ title, year: +(String(t.release_date || t.first_air_date || "").slice(0, 4)) || null,
        type: t.media_type === "tv" ? "series" : "movie",
        poster: t.poster_path ? `https://image.tmdb.org/t/p/w500${t.poster_path}` : null,
        ext: { tmdb: t.id } });
    }
    if (page >= (j.total_pages || 1)) break;
  }
  if (!items.length) throw new Error("قائمة TMDB فارغة أو غير عامة");
  const truncated = totalPages > 20 || (totalResults != null && items.length < totalResults);
  return { ok: true, source: "tmdb-list", list: id, total: totalResults ?? items.length,
    returned: items.length, truncated, complete: !truncated, items };
}
async function anilistAdapter(user, kind) {
  const clean = String(user || "").trim();
  if (!clean) throw Object.assign(new Error("أرسل اسم مستخدم AniList"), { status: 400 });
  const data = await anilistGql("query($u:String){MediaListCollection(userName:$u,type:ANIME){lists{name status entries{media{id title{romaji english} seasonYear format coverImage{large} genres}}}}}", { u: clean });
  if (!data) throw new Error("AniList: مستخدم غير موجود أو قائمة خاصة");
  const j = { data };
  const items = [], seen = new Set();
  for (const l of j.data.MediaListCollection?.lists || []) {
    const st = String(l.status || l.name || "").toUpperCase();
    /* Default import = planning only, never every status mixed
       (completed/dropped/paused are not a watchlist). */
    if (kind === "watched" ? !/COMPLETED|REPEATING/.test(st)
        : !/PLANNING/.test(st)) continue;
    for (const e of l.entries || []) { const m = e.media || {};
      const title = m.title?.english || m.title?.romaji;
      if (!title || seen.has(m.id)) continue; seen.add(m.id);
      items.push({ title, originalTitle:m.title?.romaji&&m.title.romaji!==title?m.title.romaji:null, englishTitle:m.title?.english||null, akaTitles:m.title?.romaji&&m.title.romaji!==title?[m.title.romaji]:[], year: m.seasonYear || null, type: "anime", poster: m.coverImage?.large || null, genres: m.genres || [], ext: { anilist: m.id } }); } }
  if (!items.length) throw new Error("قائمة AniList فارغة أو خاصة");
  return { ok: true, source: "anilist-list", user: clean, total: items.length, returned: items.length, truncated: false, complete: true, items };
}
async function malAdapter(user, kind) {
  const clean = String(user || "").replace(/[^a-z0-9_-]/gi, "");
  if (!clean) throw Object.assign(new Error("أرسل اسم مستخدم MyAnimeList"), { status: 400 });
  const items = []; let malTotal = null, malHasNext = false;
  for (let page = 1; page <= 10; page++) {
    const text = await fetchText(`https://api.jikan.moe/v4/users/${clean}/animelist?status=${kind === "watched" ? "completed" : "plan_to_watch"}&page=${page}`);
    const j = JSON.parse(text);
    for (const d of j.data || [])
      items.push({ title: d.title_english || d.title, originalTitle:d.title&&d.title!==d.title_english?d.title:null, englishTitle:d.title_english||null, akaTitles:d.title&&d.title!==d.title_english?[d.title]:[], year: d.year || d.aired?.prop?.from?.year || null,
        type: "anime", poster: d.images?.jpg?.large_image_url || null, ext: { mal: d.mal_id } });
    malTotal = j.pagination?.items?.total ?? malTotal;
    malHasNext = !!j.pagination?.has_next_page;
    if (!malHasNext) break;
  }
  if (!items.length) throw new Error("قائمة MyAnimeList فارغة أو خاصة");
  const truncated = malHasNext || (malTotal != null && items.length < malTotal);
  return { ok: true, source: kind === "watched" ? "mal-completed" : "mal-plan-to-watch", user: clean,
    total: malTotal ?? items.length, returned: items.length, truncated, complete: !truncated, items };
}
export const ADAPTER_PATHS = ["/search?q=", "/releases", "/news", "/news-article?url=", "/trending", "/awards", "/boxoffice", "/onthisday?month=&day=", "/poster?title=&year=&type=","/poster-img?u=", "/trailer?title=&year=", "/where?title=&year=&type=&country=EG", "/ratings-lookup?title=&year=&type=","/ratings-batch?source=&items=", "/letterboxd?user=", "/rottentomatoes?url=", "/trakt?user=", "/tmdb?list=", "/anilist?user=", "/mal?user=", "/title-info?title=&year=&type=&id=", "/person?id=nm...&name=", "/episodes?title=&year=&type=&id=", "/translate?q=", "/genre?key=&after=", "/reviews?title=&year=&type=&id=&alt=&rt=&lb=","/related?title=&year=&type=&id=&alt=","/cards?items=","/detail?title=&year=&type=&id=&alt=&country=EG"];
/* 2026-12-25 (The Aviator «النبذة غير متاحة»): synopsis translation
   was ONE client source (MyMemory anonymous quota -> 429), so a real
   English plot existed but Arabic failed. Server-side alternate:
   Google gtx then MyMemory from the Worker (different quota/IP).
   Returns only real Arabic; failure is honest ok:false. */
/* 2026-12-26 quality root (Ahmad read the Tangles synopsis:
   «القصه اقرا كده وقولي ايه رأيك» — ركيكة). Verified live: the
   text was Google gtx verbatim («تجريد ميدج من شخصية ميدج
   النابضة بالحياة… الجمال الناقص لعائلتها»). Bing Translator's
   LLM mode (usedLLM:true) renders natural fusha for the same
   text («انتزاع شخصية ميدج… سرعان ما تدرك… جمال عائلتها غير
   الكامل»). It is now the FIRST engine for every translation
   this proxy serves (synopsis, news, reviews); Google gtx and
   MyMemory remain honest fallbacks. Token/IG are scraped from
   the public translator page and cached per isolate (~1h);
   a rejected token refreshes once. Whole text in one request —
   sentence chunking broke pronoun/context flow. */
let _bingTr=null; /* {ig,key,token,exp} */
async function bingTranslateToken(force,ms=4000){
  if(!force&&_bingTr&&Date.now()<_bingTr.exp) return _bingTr;
  const r=await fetchTimeout("https://www.bing.com/translator",
    {headers:{"User-Agent":"Mozilla/5.0 (Linux; Android 14; Redmi Note 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"}},ms);
  if(!r.ok) return null;
  const html=await r.text();
  const ig=(html.match(/IG:"([^"]+)"/)||[])[1];
  const m=html.match(/params_AbusePreventionHelper\s*=\s*\[(\d+),"([^"]+)",(\d+)\]/);
  if(!ig||!m) return null;
  /* 2026-12-26: Bing began 401ing token-only requests (session
     cookies + Referer now required; verified live: without them
     401, with them 200 usedLLM). Carry the page session.
     Later same day (Ahmad: «ليه ترجمة النقاد غير متاحه»): desktop
     Chrome UA from a datacenter IP 401s even WITH cookies, while
     Android Chrome UA returns 200 usedLLM — verified live both
     ways. Bing calls therefore carry a mobile UA. */
  let cookie=""; try{ cookie=(r.headers.getSetCookie?.()||[]).map(c=>c.split(";")[0]).join("; "); }catch{}
  _bingTr={ig,key:m[1],token:m[2],cookie,exp:Date.now()+Math.min(Number(m[3])||3600000,3600000)-60000};
  return _bingTr;
}
async function bingTranslate(t){
  /* one bounded budget for the whole Bing path (token + post +
     one token refresh on a fast rejection), never 2x(8s+9s) */
  const deadline=Date.now()+9000, left=()=>deadline-Date.now();
  for(let attempt=0;attempt<2&&left()>1200;attempt++){
    const tk=await bingTranslateToken(attempt>0,Math.min(4000,left())).catch(()=>null);
    if(!tk) return null;
    try{
      const r=await fetchTimeout(`https://www.bing.com/ttranslatev3?isVertical=1&IG=${tk.ig}&IID=translator.5023.1`,
        {method:"POST",
         headers:{"User-Agent":"Mozilla/5.0 (Linux; Android 14; Redmi Note 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
                  "Content-Type":"application/x-www-form-urlencoded",
                  ...(tk.cookie?{Cookie:tk.cookie}:{}),
                  Referer:"https://www.bing.com/translator",Origin:"https://www.bing.com"},
         body:new URLSearchParams({fromLang:"en",to:"ar",text:t,token:tk.token,key:tk.key}).toString()},Math.min(5000,Math.max(800,left())));
      if(!r.ok){ _bingTr=null; continue; }
      const j=await r.json().catch(()=>null);
      const out=j?.[0]?.translations?.[0]?.text||"";
      if(out&&/[\u0600-\u06FF]/.test(out)) return out.trim();
      _bingTr=null;
    }catch{ _bingTr=null; }
  }
  return null;
}
export function isArabicDominant(t){
  const ar=(String(t||"").match(/[\u0600-\u06FF]/g)||[]).length;
  const lat=(String(t||"").match(/[A-Za-z]/g)||[]).length;
  return ar>0&&ar/(ar+lat)>=0.6;
}
export function splitTranslateChunks(t,max=800){
  const chunks=[]; let cur="";
  const push=()=>{ if(cur.trim()) chunks.push(cur.trim()); cur=""; };
  for(const para of String(t||"").split(/\n{2,}/)){
    for(const sent of para.split(/(?<=[.!؟])\s+/)){
      let piece=sent;
      while(piece.length>max){ const cut=piece.lastIndexOf(" ",max);
        const head=cut>max*0.5?piece.slice(0,cut):piece.slice(0,max);
        if((cur+" "+head).trim().length>max) push();
        cur=(cur+" "+head).trim(); push(); piece=piece.slice(head.length).trim(); }
      if((cur+" "+piece).trim().length>max&&cur) push();
      cur=(cur+" "+piece).trim();
    }
    if(cur) cur+="\n\n";
  }
  push(); return chunks;
}
async function translateChunk(t) {
  const bing=await bingTranslate(t).catch(()=>null);
  if(bing) return { ok:true, source:"bing-llm", text:decodeEntities(bing) };
  try {
    const r = await fetchTimeout(`https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl=ar&dt=t&q=${encodeURIComponent(t)}`,
      { headers: { "User-Agent": UA } }, 5000);
    if (r.ok) { const j = await r.json().catch(() => null);
      const out = Array.isArray(j?.[0]) ? j[0].map(x => x?.[0] || "").join("").trim() : "";
      if (out && /[\u0600-\u06FF]/.test(out)) return { ok: true, source: "google-gtx", text: decodeEntities(out) }; }
  } catch {}
  /* MyMemory rejects >~500 chars — chunk by sentence, never
     silently truncate the synopsis to its first 420 chars */
  const chunks=[]; let cur="";
  for(const sent of t.split(/(?<=[.!؟])\s+/)){
    if((cur+" "+sent).trim().length>420&&cur){ chunks.push(cur.trim()); cur=sent; }
    else cur=(cur+" "+sent).trim();
    while(cur.length>420){ chunks.push(cur.slice(0,420)); cur=cur.slice(420); } }
  if(cur.trim()) chunks.push(cur.trim());
  const parts=await Promise.all(chunks.map(async c=>{
    try {
      const r = await fetchTimeout(`https://api.mymemory.translated.net/get?q=${encodeURIComponent(c)}&langpair=en|ar`,
        { headers: { "User-Agent": UA } }, 5000);
      if (r.ok) { const j = await r.json().catch(() => null);
        const out = j?.responseData?.translatedText || "";
        if (out && /[\u0600-\u06FF]/.test(out) && !/QUERY LENGTH|INVALID|QUOTA/i.test(out)) return out; }
    } catch {}
    return null;
  }));
  if(parts.some(x=>!x)) parts.length=0;
  if(parts.length) return { ok:true, source:"mymemory", text:decodeEntities(parts.join(" ")) };
  return { ok: false, source: "translate", text: null, error: "تعذّرت الترجمة الآن من كل المصادر" };
}

/* v355 proper-name translation protection (Ahmad 2026-12-29:
   Metacritic «this Peanuts feels familiar» -> «هذا الفول السوداني»).
   Work/franchise/character/proper names are NAMES, never ordinary
   words: explicit title/alt variants plus capitalized proper
   phrases in the text are placeholder-protected before every
   engine and restored after, so Peanuts stays Peanuts. Ordinary
   lowercase words are untouched. */

export const TR_MONTHS_AR={january:"يناير",february:"فبراير",march:"مارس",april:"أبريل",may:"مايو",june:"يونيو",july:"يوليو",august:"أغسطس",september:"سبتمبر",october:"أكتوبر",november:"نوفمبر",december:"ديسمبر"};
export const TR_COMMON=new Set("the a an and or but if then than that this these those there here with from into over under after before when while where which what who whom whose why how all any some no not only also just very much many more most less least first second third new old big little great good bad best worst lot lots here ignore starts start started begins begin filming production release released date confirmed author bestselling crime thriller heist spin sequel ahead officially age sets set".split(" "));
export function normalizeTranslationSource(text){
  let t=String(text||"");
  t=t.replace(/\b(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})(?:st|nd|rd|th)?(?:,\s*(\d{4}))?\b/gi,
    (m,mo,d,y)=>`${Number(d)} ${TR_MONTHS_AR[mo.toLowerCase()]}${y?" "+y:""}`);
  t=t.replace(/\b(\d{1,2})(?:st|nd|rd|th)?\s+(January|February|March|April|May|June|July|August|September|October|November|December)(?:\s+(\d{4}))?\b/gi,
    (m,d,mo,y)=>`${Number(d)} ${TR_MONTHS_AR[mo.toLowerCase()]}${y?" "+y:""}`);
  t=t.replace(/\bLos Angeles\b/g,"لوس أنجلوس").replace(/\bNew York\b/g,"نيويورك");
  t=t.replace(/(?:\b[A-Z][A-Z'’.-]{1,}\b[ ,:;]*){3,}/g,run=>{
    let first=true;
    return run.replace(/\b[A-Z][A-Z'’.-]{1,}\b/g,w=>{
      const low=w.toLowerCase().replace(/’/g,"'");
      const out=TR_COMMON.has(low.replace(/'s$/,""))?(first?low[0].toUpperCase()+low.slice(1):low)
        :(w.length<=3?w:low[0].toUpperCase()+low.slice(1));
      first=false; return out; }); });
  return t;
}

/* v365 headline subject structure: coordinated subjects
   («Tracker & Taylor Sheridan's Yellowstone Sequel…») must not
   merge into a descriptor attached to the first subject. */
export function headlineSubjectNames(source){
  const t=String(source||"").trim(), out=[];
  const coord=t.match(/^([A-Z][\w'’.-]*(?:\s+[A-Z][\w'’.-]*){0,3})\s*(?:&|\band\b)\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,2})[’']s\s+(?:\d+-Part\s+)?([A-Z][\w'’.-]*(?:\s+[A-Z][\w'’.-]*){0,3}?)\s+(?:Sequel|Prequel|Spin-?Off|Series|Film|Movie|Franchise)\b/);
  if(coord) out.push(coord[1],coord[2],coord[3]);
  for(const m of t.matchAll(/\b([A-Z][\w'’.-]*(?:\s+[A-Z][\w'’.-]*){0,3}?)\s+(?:Sequel|Prequel|Spin-?Off|Franchise)\b/g))
    out.push(m[1].replace(/^(?:the|a|an|new)\s+/i,"").replace(/^\d+-Part\s+/i,"").replace(/^Part\s+/i,""));
  return [...new Set(out.map(v=>v.trim()).filter(v=>v.length>=3&&!TR_COMMON.has(v.toLowerCase())))];
}
export function headlineStructureOk(source,out){
  const t=String(source||""), txt=String(out||"");
  const coord=t.match(/^([A-Z][\w'’.-]*(?:\s+[A-Z][\w'’.-]*){0,3})\s*(?:&|\band\b)\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,2})[’']s\s+(?:\d+-Part\s+)?([A-Z][\w'’.-]*(?:\s+[A-Z][\w'’.-]*){0,3}?)\s+(?:Sequel|Prequel|Spin-?Off|Series|Film|Movie|Franchise)\b/);
  if(!coord) return true;
  const esc=v=>v.replace(/[.*+?^${}()|[\]\\]/g,"\\$&");
  const first=esc(coord[1]);
  if(new RegExp(`(?:من|لدى|في)\\s+${first}\\b`,"i").test(txt)) return false;
  if(new RegExp(`(?:تكملة|جزء|مسلسل|فيلم|عمل)[^،.]{0,50}${first}\\b`,"i").test(txt)
     &&!/و\s*(?:تكملة|جزء|مسلسل|فيلم)/.test(txt)) return false;
  const hasFirst=new RegExp(first,"i").test(txt);
  const hasSecond=new RegExp(esc(coord[2]),"i").test(txt)||/تايلور|شيريدان/.test(txt)
    ||new RegExp(esc(coord[3]),"i").test(txt)||/يلوستون/.test(txt);
  return hasFirst&&hasSecond&&/و/.test(txt);
}
export function translationQualityOk(source,out,names){
  const src=String(source||""), txt=decodeEntities(String(out||"")).trim();
  if(!txt||/MMZ\s*PROPER/i.test(txt)) return false;
  const ar=(txt.match(/[\u0600-\u06FF]/g)||[]).length;
  if(ar<4) return false;
  const norm=v=>String(v||"").toLowerCase().replace(/[’']/g,"").replace(/[^a-z0-9\u0600-\u06FF]+/g," ").trim();
  if(src.length>25&&norm(txt).includes(norm(src))) return false;
  /* v362: a work title is one name. «Sympathy For Mr / الانتقام»
     (full title in source, split in output) is literal garble:
     reject and retry another engine/protection mode. */
  for(const name of names||[]){
    const words=String(name||"").trim().split(/\s+/).filter(Boolean);
    if(words.length<3) continue;
    const full=norm(name), prefix=norm(words.slice(0,-1).join(" "));
    if(full&&prefix&&norm(src).includes(full)&&norm(txt).includes(prefix)&&!norm(txt).includes(full))
      return false;
  }
  let residue=" "+txt+" ";
  for(const name of properNameVariants(names||[]))
    residue=residue.replace(new RegExp(name.replace(/[.*+?^${}()|[\]\\]/g,"\\$&"),"gi")," ");
  residue=residue.replace(/\b(?:Netflix|HBO|Max|Disney\+|Hulu|Peacock|Paramount\+|Apple TV\+|Prime Video|Crunchyroll|IMDb|Rotten Tomatoes|Letterboxd|Metacritic|Collider|Screen Rant|SlashFilm|MCU|BS|X)\b/gi," ");
  const latin=residue.match(/[A-Za-z][A-Za-z'’.-]*/g)||[];
  if(/(?:\b[A-Za-z][A-Za-z'’.-]*\b[ ,:;]*){5,}/.test(residue)) return false;
  if(/(?:\b[A-Z]{2,}\b[ ,:;]*){3,}/.test(txt)) return false;
  if(!headlineStructureOk(src,txt)) return false;
  const arWords=(txt.match(/[\u0600-\u06FF]+/g)||[]).length;
  return latin.length<=Math.max(8,arWords*0.9);
}
export function properNameVariants(names){
  const out=new Set();
  for(const raw of names||[]){
    const t=String(raw||"").trim(); if(!t||/[\u0600-\u06FF]/.test(t)) continue;
    const core=t.split(/[:–—-]/)[0].trim();
    for(const v of [t,core,t.replace(/^the\s+/i,""),core.replace(/^the\s+/i,""),
      t.replace(/\s+(movie|film|series|show)$/i,""),
      core.replace(/\s+(movie|film|series|show)$/i,""),
      t.replace(/^the\s+/i,"").replace(/\s+(movie|film|series|show)$/i,"")])
      if(v&&v.length>=3&&v.split(/\s+/).length<=7&&!/^(the|movie|film|series|show)$/i.test(v)) out.add(v);
  }
  return [...out].sort((a,b)=>b.length-a.length).slice(0,24);
}
export function protectProperNames(text,names,explicitOnly=false){
  let t=String(text||""); const map=[];
  const explicit=properNameVariants(names);
  const auto=new Set();
  const common=new Set(["The","This","That","These","Those","There","Their","They","Then","Than","With","From","Into","Over","Under","After","Before","When","While","Where","Which","What","Who","Whom","His","Her","Hers","Its","Our","Your","Mine","But","And","For","Not","One","Two","First","Second","New","Old","Big","Little","Great","Good","Bad","Best","Worst","More","Most","Less","Much","Many","Such","Same","Other","Another","Every","Each","All","Any","Some","No","Yes","If","In","On","At","By","To","Of","A","An","I","It","He","She","We","You","As","So","Up","Down","Out","Off","Per","Via"]);
  const words=t.match(/[A-Za-z][A-Za-z'’.-]*/g)||[];
  const titleCase=words.length>=4&&words.filter(w=>/^[A-Z]/.test(w)).length/words.length>=0.55;
  if(!titleCase) for(const m of t.matchAll(/(?<![.!?]\s|^)(?<![.!?]\s\s)\b([A-Z][a-z]+(?:\s+(?:[A-Z][a-z]+|of|the|and|de|la|le|von|van)){0,3})\b/g)){
    const v=m[1].trim();
    if(v.length>=3&&!common.has(v.split(/\s+/)[0])) auto.add(v);
  }
  for(const m of t.matchAll(/\b([A-Z]{2,6})\b/g)) if(!TR_COMMON.has(m[1].toLowerCase())) auto.add(m[1]);
  const all=[...new Set([...explicit,...(explicitOnly?[]:auto)])].sort((a,b)=>b.length-a.length).slice(0,32);
  for(const name of all){
    const re=new RegExp("(?<![\\p{L}\\p{N}])"+name.replace(/[.*+?^${}()|[\]\\]/g,"\\$&")+"(?![\\p{L}\\p{N}])",name.trim().split(/\s+/).length>=3?"giu":"gu"); /* v362 multiword titles case-insensitive; ordinary single words untouched */ /* case-insensitive proper names */
    if(!re.test(t)) continue;
    const token=`MMZPROPER${map.length}Z`;
    map.push({token,name});
    t=t.replace(re,token);
  }
  return {text:t,map};
}
export function restoreProperNames(text,map){
  let t=String(text||"");
  for(const {token,name} of map||[]){
    const n=token.match(/\d+/)[0];
    t=t.replace(new RegExp(`MMZ\\s*PROPER\\s*${n}\\s*Z`,"gi"),name);
  }
  return t;
}

async function translateLookup(text,names) {
  const raw0 = decodeEntities(String(text || ""));
  if (!raw0.trim()) throw Object.assign(new Error("أرسل q للنص المراد ترجمته"), { status: 400 });
  if (raw0.length > 20000) throw Object.assign(new Error("النص أطول من الحد المسموح للترجمة"), { status: 413 });
  if (isArabicDominant(raw0)) return { ok: true, source: "already-arabic", text: raw0, complete: true, partial: false, failedSources: [] };
  const t = normalizeTranslationSource(raw0);
  const attempt=async explicitOnly=>{
    const prot=protectProperNames(t,names,explicitOnly);
    if (prot.text.length <= 900) { const one = await translateChunk(prot.text);
      const restored=one.text?restoreProperNames(one.text,prot.map):null;
      return restored&&translationQualityOk(raw0,restored,names)
        ? { ...one, text:restored, complete:true, partial:false, failedSources:[] } : null; }
    const parts = [], engines = [];
    for (const chunk of splitTranslateChunks(prot.text)) {
      const r = await translateChunk(chunk);
      const restored=r.text?restoreProperNames(r.text,prot.map):null;
      if (!r.ok || !restored || !translationQualityOk(chunk,restored,names)) return null;
      parts.push(restored); engines.push(r.source);
    }
    const joined=parts.join("\n\n");
    return translationQualityOk(raw0,joined,names)
      ? { ok:true, source:"chunked", engines, text:joined, chunks:parts.length, complete:true, partial:false, failedSources:[] } : null;
  };
  return await attempt(false) || await attempt(true) ||
    { ok:false, source:"translate", text:null, error:"تعذّرت ترجمة النص كاملًا الآن",
      complete:false, partial:true, failedSources:["translate"] };
}
/* 2026-12-25 genre pages endless (Ahmad: «سيرة» had one film):
   IMDb advancedTitleSearch by genre, quality-gated (rating>=6.5,
   votes>=3000), most-voted first, cursor pages of 60. Verified
   live: Biography total 1568 under these gates, pageInfo cursor
   works; genre ids are IMDb's own (Sci-Fi, not Science Fiction). */
const GENRE_IDS = { drama:"Drama", thriller:"Thriller", comedy:"Comedy",
  crime:"Crime", action:"Action", romance:"Romance", mystery:"Mystery",
  animation:"Animation", fantasy:"Fantasy", scifi:"Sci-Fi", horror:"Horror",
  adventure:"Adventure", history:"History", war:"War", musical:"Musical",
  biography:"Biography", family:"Family", sport:"Sport", western:"Western",
  documentary:"Documentary" };
async function genreLookup(key, after) {
  const gid = GENRE_IDS[String(key || "").toLowerCase()];
  if (!gid) throw Object.assign(new Error("نوع غير معروف: " + key), { status: 400 });
  const data = await graphql(
    `query($after:String){ advancedTitleSearch(first:60, after:$after,
      constraints:{ genreConstraint:{allGenreIds:["${gid}"]},
        titleTypeConstraint:{anyTitleTypeIds:["movie","tvSeries","tvMiniSeries"]},
        userRatingsConstraint:{aggregateRatingRange:{min:6.5}, ratingsCountRange:{min:3000}} },
      sort:{sortBy:USER_RATING_COUNT, sortOrder:DESC}){
      total pageInfo{ hasNextPage endCursor }
      edges{ node{ title{ ${TITLE_FIELDS} } } } } }`,
    { after: after || null }, "US", 12000);
  const search = data?.advancedTitleSearch;
  const items = (search?.edges || []).map(e => mapTitle(e.node?.title)).filter(Boolean)
    .map(x => ({ ...x,
      ext: x.imdbId ? { imdb: x.imdbId } : null,
      imdb: x.imdbRating ?? null }));
  return { ok: true, source: "imdb-genre", genre: key, total: search?.total ?? items.length,
    returned: items.length, truncated: !!search?.pageInfo?.hasNextPage,
    complete: !search?.pageInfo?.hasNextPage,
    items, cursor: search?.pageInfo?.endCursor || null,
    hasNext: !!search?.pageInfo?.hasNextPage };
}

const IMPORT_PATHS=new Set(["/letterboxd","/rottentomatoes","/trakt","/tmdb","/anilist","/mal"]);
function cacheControlBase(path,result){
  if(IMPORT_PATHS.has(path)) return "private, no-store";
  const partial=result?.partial||result?.complete===false||(result?.failedSources||[]).length>0;
  if(path==="/translate") return result?.ok?"public, max-age=21600":"no-store";
  if(path==="/news-article") return result?.complete?"public, max-age=21600":result?.body?"public, max-age=300":"no-store";
  if(path==="/news"||path==="/awards")
    return !(result?.items||[]).length?"public, max-age=60":partial?"public, max-age=120":"public, max-age=1800";
  if(path==="/trending"||path==="/boxoffice") return partial?"public, max-age=300":"public, max-age=3600";
  if(path==="/releases") return partial?"public, max-age=300":"public, max-age=21600";
  if(path==="/reviews"){
    const all=[...(result?.critics||[]),...(result?.audience||[])];
    if(!all.length||partial) return "public, max-age=300";
    if(all.some(r=>!r.translated&&!isArabicDominant(r.text||""))) return "public, max-age=300";
    return "public, max-age=21600";
  }
  if(path==="/poster") return result?.shadow?"no-store":result?.poster&&result.complete&&!(result.failedSources||[]).length?"public, max-age=21600":result?.poster?"public, max-age=300":"no-store"; /* failed/no-key poster answers never edge-cached: a stale TMDB failure hid every poster after the secret was added; shadow comparisons are diagnostics, never cacheable decisions */
  if(path==="/trailer") return result?.videoId?"public, max-age=21600":"public, max-age=300";
  if(path==="/where") return result?.matched&&(result?.offers||[]).length?"public, max-age=3600":"public, max-age=600";
  if(path==="/title-info") return result?.found&&!partial?"public, max-age=21600":"public, max-age=300";
  if(path==="/episodes") return result?.found&&!partial?"public, max-age=21600":"public, max-age=300";
  if(path==="/related") return (result?.franchise||[]).length||(result?.similar||[]).length
    ?(partial?"public, max-age=300":"public, max-age=21600"):"public, max-age=300";
  if(path==="/search") return (result?.items||[]).length&&!partial?"public, max-age=3600":"no-store"; /* empty/partial search never cached: a stale empty answer hid «ليلة باظت خالص» on Ahmad phone */
  if(path==="/ratings-lookup"){
    const got=[result?.imdb,result?.rt,result?.lb].filter(v=>v!=null).length;
    return got===3?"public, max-age=21600":got?"public, max-age=900":"public, max-age=300";
  }
  if(path==="/genre") return partial?"public, max-age=300":(result?.items||[]).length?"public, max-age=3600":"public, max-age=300";
  if(path==="/ratings-batch") return "no-store"; /* v356: shared reuse is per-work/source below; a whole-batch edge copy would freeze missing sources and batch composition */
  if(path==="/cards"){ const its=result?.items||[];
    const done=result?.mode==="poster"
      ?its.filter(x=>x.posterBand!=null).length
      :its.filter(x=>x.posterBand!=null&&(x.imdbRating??x.imdb)!=null&&x.rt!=null&&x.lb!=null).length;
    return its.length&&done===its.length?"public, max-age=21600":done?"public, max-age=900":"public, max-age=300"; }
  if(path==="/detail") return result?.complete&&!partial?"public, max-age=21600":"public, max-age=300";
  if(path==="/onthisday") return partial?"public, max-age=300":"public, max-age=21600";
  if(path==="/person") return result?.found&&!partial?"public, max-age=21600":"public, max-age=300";
  return `public, max-age=${CACHE_TTL_SEC}`;
}
export function cacheControlFor(path,result){
  const base=cacheControlBase(path,result);
  if(!base.startsWith("public")) return base;
  const maxAge=Number(base.match(/max-age=(\d+)/)?.[1]||0);
  const stale=maxAge>=3600?86400:maxAge>=900?3600:300;
  return `${base}, s-maxage=${maxAge}, stale-while-revalidate=${stale}`;
}
export const SHARED_CACHE_PATHS=new Set(["/search","/releases","/news","/news-article",
  "/trending","/awards","/boxoffice","/onthisday","/poster","/trailer","/where",
  "/ratings-lookup","/ratings-batch","/title-info","/person","/episodes","/translate","/genre",
  "/reviews","/related","/cards","/detail"]);
export const POSTER_POLICY_EPOCH="2026-12-29-latest-official-corroborated";
export function sharedCacheKey(requestUrl){
  const u=new URL(requestUrl), params=[...u.searchParams.entries()]
    .filter(([k])=>!["refresh","debug","shadow","_"].includes(k))
    .sort((a,b)=>a[0].localeCompare(b[0])||a[1].localeCompare(b[1]));
  u.search=""; for(const [k,v] of params) u.searchParams.append(k,v);
  /* Poster-bearing decisions must not outlive the policy that made
     them: a policy change busts the shared decision cache once,
     generally, instead of serving the old pick for its full TTL. */
  if(["/poster","/cards","/releases","/trending","/awards","/boxoffice","/onthisday","/genre","/related","/detail"].includes(u.pathname.replace(/\/+$/,"")))
    u.searchParams.append("mmzPosterPolicy",POSTER_POLICY_EPOCH);
  if(u.pathname.replace(/\/+$/,"")==="/reviews")
    u.searchParams.append("mmzReviewsEpoch","2026-12-31-v369-review-dedupe");
  if(u.pathname.replace(/\/+$/,"")==="/related")
    u.searchParams.append("mmzRelatedEpoch","2026-12-30-v364-semantic-scopes");
  return u.toString();
}
/* DETAIL BUNDLE (2026-12-28, Ahmad Ray Gunn detail: ratings
   tiles «جارٍ الجلب», cast/age loading, reviews lazy note,
   where failed, similar loading — all at once): detail open
   fired /title-info + /ratings-lookup + /where + /related +
   /reviews (+/episodes) as parallel calls from the phone and
   they starved each other on weak network, exactly like the
   per-card poster decisions. One /detail payload: every
   section computed here in parallel with its own budget, a
   slow/failed section is honestly null + named in
   failedSources (never blocks the rest), edge-cached whole. */
export async function detailBundle(parts,budgets={}){
  const names=Object.keys(parts);
  const settled=await Promise.all(names.map(async name=>{
    const budget=budgets[name]||12000;
    try{
      const v=await Promise.race([Promise.resolve().then(parts[name]),
        new Promise((_,rej)=>setTimeout(()=>rej(new Error("budget")),budget))]);
      return [name,v??null];
    }catch{ return [name,null]; }
  }));
  const out={ok:true,source:"mmz-detail"};
  const failed=[];
  for(const [name,v] of settled){
    out[name]=v;
    if(v==null||v.partial||v.complete===false||(v.failedSources||[]).length) failed.push(name);
  }
  out.failedSources=failed;
  out.partial=failed.length>0;
  out.complete=!out.partial;
  return out;
}
async function detailLookup(title,year,type,id,alt,country,rt,lb,released,env){
  /* 2026-12-28 Harry Potter detail: age/cast/episodes/where all
     «تعذّر» on phone although live payload carries PG + parents
     guide + 18 cast + OSN+ offers + episodes. Root: ratings +
     reviews + related are each a multi-source hunt; bundling all
     six sections in ONE Worker invocation blows the same
     50-subrequest free cap that killed feed enrichment, so core
     sections died with the heavy ones. Core bundle only
     (titleInfo/where/episodes — few upstream calls); ratings,
     reviews and related keep their own invocations, queued
     sequentially by the client, each with a fresh budget. */
  const parts={
    titleInfo:()=>titleInfoLookup(title,year,type,id,alt,env),
  };
  if(released) parts.where=()=>whereLookup(title,year,type,country||"EG");
  if(type==="series"||type==="anime")
    parts.episodes=()=>episodesLookup(title,year,type,id,alt);
  return detailBundle(parts,{titleInfo:40000,where:30000,episodes:40000}); /* parallel budgets: 15/10/15s expired upstream on weak routes and core sections returned null -> تعذّر (v309) */
}
async function handleAdapter(request, url, env, ctx) {
  const path = url.pathname.replace(/\/+$/, "") || "/";
  const q = k => url.searchParams.get(k) || "";
  const compute = async () => {
    if ((q("title")||"").length > 300) throw Object.assign(new Error("العنوان أطول من الحد المسموح"), { status: 400 });
    let result = null;
    if (path === "/search") result = await searchLookup(q("q") || q("title"), env);
    else if (path === "/releases") result = await releasesLookup();
    else if (path === "/news") result = await newsLookup(q("refresh")==="1");
    else if (path === "/news-article") result = await newsArticleLookup(q("url"));
    else if (path === "/trending") result = await trendingLookup(q("refresh")==="1");
    else if (path === "/awards") result = await awardsLookup(q("refresh")==="1");
    else if (path === "/boxoffice") result = await boxOfficeLookup(q("refresh")==="1");
    else if (path === "/onthisday") result = await onThisDayLookup(+q("month")||null, +q("day")||null, q("refresh")==="1", q("date")||q("localDate")||null);
    else if (path === "/poster") result = await posterLookup(q("title"), +q("year")||null, q("type")||null, q("source")||null, {imdbId:q("id")||null,director:q("director")||null,runtime:+q("runtime")||null,date:q("date")||null,anim:q("anim")==="1"?true:q("anim")==="0"?false:null,
      /* Shadow mode is local/diagnostic only: the client never sends
         shadow=1, and even an explicit request is inert unless the
         Worker environment opts in. It compares a proposed single
         server decision with the current pick; it never paints. */
      shadow:q("shadow")==="1"&&env?.MMZ_POSTER_SHADOW==="1",
      alt:q("alt")||null,category:q("category")||null,lang:q("lang")||null,country:q("country")||null,
      elcinema:/^\d+$/.test(q("elcinema"))?q("elcinema"):null,
      anilist:/^\d+$/.test(q("anilist"))?Number(q("anilist")):null,
      mal:/^\d+$/.test(q("mal"))?Number(q("mal")):null}, env);
    else if (path === "/trailer") result = await trailerLookup(q("title"), +q("year")||null,String(q("alt")||"").split("|").filter(Boolean),q("type")||null);
    else if (path === "/where") result = await whereLookup(q("title"), +q("year")||null, q("type")||null, q("country")||"EG");
    else if (path === "/ratings-lookup") result = await ratingsLookup(q("title"), +q("year")||null, q("type")||null, q("debug")==="1"&&env?.MMZ_DEBUG==="1", q("alt")||null, q("id")||null,
      {need:parseRatingsNeed(q("need")),ext:{rottentomatoes:q("rt")||null,letterboxd:q("lb")||null},ctx,origin:new URL(request.url).origin});
    else if (path === "/ratings-batch") result = await ratingsBatch(q("source"),q("items"),{ctx,origin:new URL(request.url).origin});
    else if (path === "/letterboxd") result = await letterboxdAdapter(q("user"), q("kind"));
    else if (path === "/rottentomatoes") result = await rtAdapter(q("url"));
    else if (path === "/trakt") result = await traktAdapter(q("user"), env);
    else if (path === "/tmdb") result = await tmdbAdapter(q("list") || q("url"), env);
    else if (path === "/anilist") result = await anilistAdapter(q("user"), q("kind"));
    else if (path === "/mal") result = await malAdapter(q("user"), q("kind"));
    else if (path === "/title-info") result = await titleInfoLookup(q("title"), +q("year")||null, q("type")||null, q("id")||null, q("alt")||null, env);
    else if (path === "/person") result = await personLookup(q("id"), q("name"));
    else if (path === "/episodes") result = await episodesLookup(q("title"), +q("year")||null, q("type")||null, q("id")||null, q("alt")||null);
    else if (path === "/translate") result = await translateLookup(q("q"),String(q("names")||"").split("|").filter(Boolean));
    else if (path === "/genre") result = await genreLookup(q("key"), q("after") || null);
    else if (path === "/reviews") result = await reviewsLookup(q("title"), +q("year")||null, q("type")||null, q("id")||null, q("alt")||null, q("rt")||null, q("lb")||null);
    else if (path === "/related") result = await relatedLookup(q("title"), +q("year")||null, q("type")||null, q("id")||null, q("alt")||null, env, /^\d+$/.test(q("anilist"))?Number(q("anilist")):null);
    else if (path === "/cards") result = await cardsLookup(q("items"), env, q("mode")||"both", {ctx,origin:new URL(request.url).origin});
    else if (path === "/detail") result = await detailLookup(q("title"), +q("year")||null, q("type")||null, q("id")||null, q("alt")||null, q("country")||"EG", q("rt")||null, q("lb")||null, q("released")!=="0", env);
    /* FEED PAYLOAD (radical, 2026-12-28): the feed itself carries
       the decided frame-true poster + ratings. Per-card decisions
       on Ahmad's weak network died for days (Bad Day/Violent
       Night/Ted Lasso/Jumanji barred, Chef/Ted ratings «—» on
       v297) however the client queues were tuned — the decision
       belongs in the payload, computed once here, edge/in-memory
       cached, painted instantly by the client with zero calls. */
    if(result&&FEED_ENRICH[path]) await enrichFeedResult(path,result,env,{ctx,origin:new URL(request.url).origin});
    return result;
  };
  try {
    /* Identical simultaneous reads coalesce into one upstream fan-out;
       imports (private, per-user) never coalesce or shared-cache. */
    /* Edge-cache the expensive decisions themselves: Cache-Control
       alone does not store workers.dev responses, so every phone
       re-ran the full TMDB/Letterboxd/chain fan-out on weak network
       and the decision died before landing (barred posters and
       missing ratings on Ahmad's v296 phone). */
    usageStats.requests++; usageStats.byPath[path]=(usageStats.byPath[path]||0)+1;
    const shared=SHARED_CACHE_PATHS.has(path)&&q("shadow")!=="1";
    const edgeCache=shared&&typeof caches!=="undefined"&&caches.default?caches.default:null;
    const cacheKey=edgeCache?new Request(sharedCacheKey(request.url),{method:"GET"}):null;
    if(edgeCache&&q("refresh")!=="1"){ const hit=await edgeCache.match(cacheKey).catch(()=>null);
      if(hit){ usageStats.cacheHits++;
        const headers=new Headers(hit.headers); headers.set("X-MMZ-Cache","HIT");
        return new Response(hit.body,{status:hit.status,headers}); } }
    if(edgeCache) usageStats.cacheMisses++;
    const coalesceKey=sharedCacheKey(request.url);
    if(!IMPORT_PATHS.has(path)&&inflight.has(coalesceKey)) usageStats.coalesced++;
    const result = IMPORT_PATHS.has(path) ? await compute()
      : await coalesce(coalesceKey, compute);
    if (!result) return null;
    const resp=json(request, result, 200, { "Cache-Control": cacheControlFor(path, result),
      "X-MMZ-Cache":edgeCache?"MISS":"BYPASS" });
    if(edgeCache&&resp.headers.get("Cache-Control")?.startsWith("public")){
      usageStats.cachePuts++;
      const put=edgeCache.put(cacheKey,resp.clone()).catch(()=>{});
      if(ctx?.waitUntil) ctx.waitUntil(put); else await put;
    }
    return resp;
  } catch (e) {
    return json(request, { ok: false, error: String(e?.message || e), ...(e?.needs ? { needs: e.needs } : {}) }, e?.status || 502);
  }
}



/* ===== v124 cast/director/certificate/parents-guide + person =====
   Ahmad 01:48: horizontal cast row, director, tappable person
   pages, family suitability + age rating (PG/PG-13/R/TV...).
   Verified live 2026-12-23 GraphQL: title{certificate{rating}
   principalCredits credits(first) parentsGuide{categories}} and
   name{bio birthDate primaryProfessions knownFor credits}.
   Only severity LEVELS are returned (no graphic guide text). */
/* 2026-12-28 ROOT (Ahmad: anime/animation detail «تعذّر الجلب»
   for country/language/parents-guide/cast, 100 Meters): v319
   added `gender` here to feminize maker roles, but IMDb's Name
   type has NO gender field — GraphQL validation rejected the
   WHOLE title-info/person query (live 502 «Cannot query field
   gender on type Name»), so every uncached work lost its cast,
   certificate, countries and languages; cached bundles masked
   it on previously opened works. Never guess schema fields.
   Maker gender now comes from Wikidata P21 keyed by the exact
   IMDb id claim P345 (identity-proven, one bounded call for all
   makers, failure = unknown, never a broken section); AniList
   directors carry AniList's own staff gender. */
const PERSON_FIELDS=`id nameText{text} primaryImage{url}`;
const mapPerson=(n,extra={})=>n?.id?{id:n.id,name:n.nameText?.text||"",photo:n.primaryImage?.url||null,gender:null,...extra}:null;
export function parseWikidataGenders(bindings){
  const out=new Map();
  for(const b of bindings||[]){
    const imdb=b?.imdb?.value, label=String(b?.genderLabel?.value||"").trim().toLowerCase();
    if(/^nm\d+$/.test(imdb||"")&&(label==="female"||label==="male")&&!out.has(imdb))
      out.set(imdb,label);
  }
  return out;
}
async function fillMakerGenders(people){
  const ids=[...new Set((people||[]).filter(p=>p&&!p.gender&&/^nm\d+$/.test(p.id||"")).map(p=>p.id))].slice(0,24);
  if(!ids.length) return;
  try{
    const query=`SELECT ?imdb ?genderLabel WHERE { VALUES ?imdb { ${ids.map(i=>`"${i}"`).join(" ")} } ?p wdt:P345 ?imdb; wdt:P21 ?g. SERVICE wikibase:label { bd:serviceParam wikibase:language "en". ?g rdfs:label ?genderLabel. } }`;
    const r=await Promise.race([
      fetchTimeout("https://query.wikidata.org/sparql?format=json&query="+encodeURIComponent(query),
        {headers:{"User-Agent":"MMZ/1.0 (movie app; maker gender)","Accept":"application/sparql-results+json"}},4000),
      new Promise(res=>setTimeout(()=>res(null),3500))]);
    if(!r?.ok) return;
    const genders=parseWikidataGenders((await r.json().catch(()=>null))?.results?.bindings||[]);
    for(const p of people) if(!p.gender&&genders.has(p.id)) p.gender=genders.get(p.id);
  }catch{ /* gender is decoration on a working section: unknown stays unknown */ }
}
async function resolveTitleId(title,year,type,alt){
  const names=[...new Set([title,alt].filter(Boolean))];
  for(const n of names){
    const data=await graphql(`query($s:String!){mainSearch(first:20,options:{searchTerm:$s,type:TITLE}){edges{node{entity{... on Title{id titleText{text} originalTitleText{text} releaseYear{year} titleType{id} titleGenres{genres{genre{text}}} akas(first:20){edges{node{text}}}}}}}}}`,{s:n}).catch(()=>null);
    const cands=(data?.mainSearch?.edges||[]).map(e=>e?.node?.entity).filter(Boolean);
    /* v165: same title + same year can be an anime AND its live-action
       adaptation (Insomniacs After School, both 2023). For anime the
       Animation genre is required — a live-action film/series with
       the same name can never resolve as the anime. */
    const isAnim=t=>(t.titleGenres?.genres||[]).some(g=>g?.genre?.text==="Animation");
    const hits=[...new Map(cands.filter(t=>{
      const titles=[t.titleText?.text,t.originalTitleText?.text,...(t.akas?.edges||[]).map(e=>e?.node?.text)].filter(Boolean);
      const nameOk=titles.some(x=>normU(x)===normU(title)||(alt&&normU(x)===normU(alt)));
      const y=t.releaseYear?.year;
      const yearOk=!year||(y&&Math.abs(y-year)<=1);
      const kind=typeOf(t);
      const want=type==="tv"?"series":type;
      const typeOk=!want||kind===want||(want==="anime"&&isAnim(t)&&(kind==="movie"||kind==="series"));
      return nameOk&&yearOk&&typeOk;
    }).map(t=>[t.id,t])).values()];
    if(hits.length===1) return hits[0].id;
    if(hits.length>1){
      const exact=hits.filter(t=>year&&t.releaseYear?.year===year);
      if(exact.length===1) return exact[0].id;
      return null; /* same name+year, several works: ambiguous */
    }
  }
  return null;
}
/* v125 (Ahmad 02:28 «افلام ومسلسلات وانمي»): cast/director/
   certificate/family for ALL types. Root causes found live:
   series/anime principalCredits say Creator(s) not Director
   (Breaking Bad/Game of Thrones/Frieren directors were empty);
   EG-country certificate gave 18+/PG instead of TV-MA/TV-14
   (Attack on Titan showed PG) — title-info now queries US
   certificate (PG/PG-13/R/TV-* as Ahmad asked); anime with no
   IMDb director/cast (Attack on Titan, Death Note) falls back
   to AniList staff Director + Japanese voice actors, and a
   romaji-only name (Sousou no Frieren) resolves via AniList
   english title then IMDb. AniList people get anilist:<id>
   pages via /person. */
/* 2026-12-25 root fix: every AniList call from the worker was a
   single shot with a bot UA and silent null on any failure — live
   /trending returned anime:[] and /poster returned null for Frieren
   while AniList itself was up. One shared path now: browser-like
   headers, retry on 429/5xx/network (AniList rate-limits bursts),
   honest null only after retries. */
async function anilistGql(query,variables){
  for(let attempt=0;attempt<3;attempt++){
    try{
      const res=await fetchTimeout("https://graphql.anilist.co",{method:"POST",
        headers:{"Content-Type":"application/json",Accept:"application/json",
          "User-Agent":"Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36",
          Referer:"https://anilist.co/"},
        body:JSON.stringify({query,variables})},8000);
      if(res.ok) return (await res.json().catch(()=>null))?.data||null;
      if(res.status!==429&&res.status<500) return null;
    }catch{ /* network/timeout: retry below */ }
    if(attempt<2) await new Promise(r=>setTimeout(r,600*(attempt+1)));
  }
  return null;
}
async function anilistTitleInfo(title,year){
  try{
    const data=await anilistGql(`query($s:String){Page(page:1,perPage:10){media(search:$s,type:ANIME,sort:SEARCH_MATCH){id title{romaji english} synonyms isAdult seasonYear countryOfOrigin averageScore popularity
      genres duration description(asHtml:false) characters(sort:ROLE,perPage:18){edges{node{name{full}} voiceActors(language:JAPANESE){id name{full} image{large}} en:voiceActors(language:ENGLISH){id name{full} image{large}}}}
      staff(sort:RELEVANCE,perPage:25){edges{role node{id name{full} image{large} gender}}}}}}`,{s:title});
    const exact=(data?.Page?.media||[]).filter(m=>{
      const ns=[m.title?.english,m.title?.romaji,...(m.synonyms||[])].filter(Boolean);
      return ns.some(n=>normU(n)===normU(title))
        &&(!year||!m.seasonYear||Math.abs(m.seasonYear-year)<=1); });
    if(exact.length!==1) return null; /* ambiguous same-title anime: fill nothing */
    const m=exact[0];
    const aniPhoto=u=>u&&!/\/default\.(?:jpg|png)/i.test(u)?u:null;
    const seen=new Set(); const cast=[]; const photos=[]; const characters=[];
    for(const e of m.characters?.edges||[]){
      for(const va of [...(e.voiceActors||[]),...(e.en||[])]){
        if(va?.name?.full&&e.node?.name?.full) characters.push({id:va.id,name:va.name.full,character:e.node.name.full});
        if(va?.name?.full&&aniPhoto(va.image?.large)) photos.push({id:va.id,name:va.name.full,photo:aniPhoto(va.image.large)}); }
      const va=e.voiceActors?.[0]; if(!va?.id) continue;
      /* one card per voice actor identity: a VA voicing several
         characters keeps every character on the one card instead
         of the later roles vanishing (whole-program cast audit) */
      const prevVa=cast.find(p=>p.id==="anilist:"+va.id);
      if(prevVa){ const ch=e.node?.name?.full;
        if(ch&&!String(prevVa.character||"").split(" / ").includes(ch))
          prevVa.character=[prevVa.character,ch].filter(Boolean).join(" / ");
        if(!prevVa.photo) prevVa.photo=aniPhoto(va.image?.large);
        continue; }
      seen.add(va.id);
      cast.push({id:"anilist:"+va.id,name:va.name?.full||"",photo:aniPhoto(va.image?.large),role:"voice",character:e.node?.name?.full||null}); }
    for(const e of m.staff?.edges||[])
      if(e.node?.name?.full&&aniPhoto(e.node.image?.large)) photos.push({id:e.node.id,name:e.node.name.full,photo:aniPhoto(e.node.image.large)});
    const directors=[...new Map((m.staff?.edges||[]).filter(e=>/^director$/i.test(e.role||"")&&e.node?.id)
      .map(e=>["anilist:"+e.node.id,{id:"anilist:"+e.node.id,name:e.node.name?.full||"",photo:aniPhoto(e.node.image?.large),role:"director",
        gender:/^female$/i.test(e.node.gender||"")?"female":/^male$/i.test(e.node.gender||"")?"male":null}])).values()].filter(p=>p.name);
    return {english:m.title?.english||null,romaji:m.title?.romaji||null,year:m.seasonYear||null,cast,directors,photos,characters,isAdult:!!m.isAdult,anilistId:m.id,
      anilistScore:m.averageScore??null,anilistPopularity:m.popularity??null,genres:m.genres||[],countries:m.countryOfOrigin?[m.countryOfOrigin]:[],languages:m.countryOfOrigin==="JP"?["ja"]:m.countryOfOrigin==="CN"?["zh"]:m.countryOfOrigin==="KR"?["ko"]:[],
      duration:m.duration||null,plot:m.description?String(m.description).replace(/<[^>]+>/g,"").trim()||null:null};
  }catch{ return null; }
}
/* 2026-12-25 (Ahmad: age rating ALWAYS in detail; Yellow Letters
   had no US certificate so the whole family section vanished,
   although Germany rated it FSK 12). Root fix generally: read
   IMDb's full certificates list + countries of origin in the
   same query. US rating stays primary; when it is missing or
   Not Rated/Unrated, fall back to a trusted country rating —
   origin countries first (the home rating), then established
   boards — always LABELLED with country + system (FSK 12,
   BBFC 15...) so a foreign rating never poses as a US one.
   Video/DVD/streaming/re-rating variants are last resorts.
   No rating anywhere -> certificate:null and the client shows
   «غير مصنف بعد» in an always-present section. */
const CERT_SYSTEM={DE:"FSK",GB:"BBFC",AU:"ACB",NZ:"OFLC",IE:"IFCO",NL:"Kijkwijzer",ES:"ICAA",JP:"Eirin",KR:"KMRB",IN:"CBFC",FR:"CNC",IT:"MiC",CA:"",EG:"",SA:"",AE:""};
const CERT_TRUSTED=["GB","DE","FR","CA","AU","NZ","IE","NL","ES","IT","JP","KR","IN","EG","SA","AE","CH","AT","BE","SE","NO","DK","FI","PL","PT","BR","MX","AR","ZA","SG","HK","TW"];
const certMeaningful=r=>{ const v=String(r||"").trim();
  return v&&!/^(not rated|unrated|nr|n\/a|banned|unknown)$/i.test(v)?v:null; };
export function pickCertificate(t){
  const primary=certMeaningful(t?.certificate?.rating);
  if(primary) return {certificate:primary,certificateRaw:primary,
    certificateCountry:t.certificate?.country?.id||"US",
    certificateCountryName:t.certificate?.country?.text||"United States",
    certificateSystem:/^TV-/.test(primary)?"TV":(CERT_SYSTEM[t.certificate?.country?.id||"US"]||""),
    certificateFallback:false,
    certificateReason:t.certificate?.ratingReason||null};
  const all=(t?.certificates?.edges||[]).map(e=>e?.node).filter(n=>certMeaningful(n?.rating)&&n?.country?.id);
  if(!all.length) return {certificate:null,certificateRaw:null,certificateCountry:null,
    certificateCountryName:null,certificateSystem:null,certificateFallback:false,certificateReason:null};
  const origin=(t?.countriesOfOrigin?.countries||[]).map(c=>c?.id).filter(Boolean);
  const order=[...origin,...CERT_TRUSTED.filter(c=>!origin.includes(c)),
    ...all.map(n=>n.country.id).filter(c=>!origin.includes(c)&&!CERT_TRUSTED.includes(c)).sort()];
  const variant=n=>(n.attributes||[]).some(a=>/video|dvd|blu-?ray|streaming|re-?rating|tv rating/i.test(a?.text||""));
  let pick=null;
  for(const pass of [0,1]){ for(const cc of order){
    pick=all.find(n=>n.country.id===cc&&(pass===1||!variant(n)));
    if(pick) break; } if(pick) break; }
  if(!pick) pick=all[0];
  const raw=certMeaningful(pick.rating), system=CERT_SYSTEM[pick.country.id]||"";
  /* Numeric home ratings read as their system (DE «12» = FSK 12);
     already-labelled ratings (MA15+, M/12, Tous publics) stay as-is. */
  const display=system&&/^[0-9]+\+?$/.test(raw)?`${system} ${raw.replace(/\+$/,"")}`:raw;
  return {certificate:display,certificateRaw:raw,
    certificateCountry:pick.country.id,certificateCountryName:pick.country.text||pick.country.id,
    certificateSystem:system||null,certificateFallback:true,
    certificateReason:pick.ratingReason||null};
}
/* 2026-12-25 (Ahmad, Panic Carefully): lead character names were
   blank app-wide whenever IMDb had not announced them yet, and the
   old cast pass could also LOSE a known character: it read only
   credits(first:100), skipped principal Stars, and deduped by
   person before merging, so a duplicate credit carrying the
   character name was discarded. One merge for every title:
   principal Stars first (billing order), then full credits;
   duplicate credits for one person union their character names
   and fill a missing photo; a genuinely unannounced role stays
   character:null so the client can say so honestly instead of
   leaving a silent gap. */
/* Identity guard for cross-source photo/character fills: a name
   is not a person. Two different AniList staff IDs under one
   normalized name make that name ambiguous — it fills nothing,
   rather than risking another person's photo on this cast card. */
export function uniquePersonPhotoMap(photos){
  const byName=new Map();
  for(const p of photos||[]){
    if(!p?.id||!p?.name||!p?.photo) continue;
    const k=normU(p.name), prev=byName.get(k);
    if(prev&&prev.id!==p.id) byName.set(k,{ambiguous:true});
    else if(!prev?.ambiguous) byName.set(k,{id:p.id,photo:p.photo});
  }
  return byName;
}
export function uniquePersonCharacterMap(rows){
  const byName=new Map();
  for(const p of rows||[]){
    if(!p?.id||!p?.name||!p?.character) continue;
    const k=normU(p.name), prev=byName.get(k);
    if(prev&&prev.id!==p.id) byName.set(k,{ambiguous:true});
    else if(!prev?.ambiguous) byName.set(k,{id:p.id,
      character:[...new Set([...(prev?.character||[]),p.character])]});
  }
  return byName;
}
export function dedupeRoles(parts){
 const norm=x=>String(x).toLowerCase().replace(/[^a-z0-9]+/g," ").trim();
 const uniq=[...new Set((parts||[]).map(x=>String(x).trim()).filter(Boolean))];
 return uniq.filter((x,i)=>!uniq.some((y,j)=>j!==i
  &&norm(y).split(" ").length>norm(x).split(" ").length
  &&(" "+norm(y)+" ").includes(" "+norm(x)+" ")));
}
export function mergeCastCredits(principalStars,creditEdges,limit=18){
  const byId=new Map();
  const add=(c,principal)=>{
    if(!c?.name?.id) return;
    if(!principal&&!/^(actor|actress)$/i.test(c.category?.text||"")) return;
    const chars=(c.characters||[]).flatMap(x=>String(x?.name||"").split(" / ")).map(x=>x.trim()).filter(Boolean);
    const prev=byId.get(c.name.id);
    if(prev){
      if(!prev.photo&&c.name.primaryImage?.url) prev.photo=c.name.primaryImage.url;
      prev.character=dedupeRoles([...String(prev.character||"").split(" / "),...chars]).join(" / ")||null;
      return;
    }
    byId.set(c.name.id,mapPerson(c.name,{role:"cast",character:dedupeRoles(chars).join(" / ")||null}));
  };
  (principalStars||[]).forEach(c=>add(c,true));
  (creditEdges||[]).forEach(c=>add(c,false));
  return [...byId.values()].filter(Boolean).slice(0,limit);
}

/* 2026-12-26 (Ahmad, Werwulf: «هل فعلا الأدوار غير معلنه»):
   verified — roles ARE announced (Bodhi Rae Breathnach = Girl,
   Lily-Rose Depp = Woman, Willem Dafoe = Old Hunter) but IMDb
   GraphQL still returns characters:null for them, so MMZ honestly
   printed «الشخصية غير معلنة بعد» for announced roles. Root fix
   generally: when IMDb leaves a cast character blank, fill ONLY
   that gap from the work's English Wikipedia cast list, accepted
   only when the page is provably the same work (>=2 exact cast-name
   overlaps with IMDb's own cast, and no year conflict). A role no
   source announces stays null — never invented. */
export function parseWikiCast(wikitext){
  const out=new Map();
  const clean=v=>String(v||"")
    .replace(/<ref[\s\S]*?(?:\/>|<\/ref>)/gi," ")
    .replace(/\{\{[^{}]*\}\}/g," ")
    .replace(/\[\[(?:[^\]|]*\|)?([^\]]+)\]\]/g,"$1")
    .replace(/'+/g,"").replace(/\s+/g," ").trim();
  const lines=String(wikitext||"").split(/\n/);
  let inCast=false;
  for(const line of lines){
    const head=line.match(/^==+\s*([^=]+?)\s*==+\s*$/);
    if(head){ inCast=/cast|characters/i.test(head[1]); continue; }
    if(!inCast) continue;
    const m=line.match(/^\*+\s*(.+?)\s+as\s+(.+?)\s*$/i);
    if(!m) continue;
    const actor=clean(m[1]).replace(/\s*\([^)]*\)\s*$/,"").trim();
    let character=clean(m[2]).replace(/\s*\([^)]*\)\s*$/,"").replace(/[.;,]+$/,"").trim();
    if(actor&&character&&actor.length<80&&character.length<90)
      out.set(normU(actor),character);
  }
  return out;
}
async function wikiCastCharacters(title,year,type,cast){
  const names=[...new Set([title].filter(Boolean))];
  const suffix=/^(tv|series|episode|anime)$/i.test(type||"")?"TV series":"film";
  const pages=[];
  for(const n of names){
    if(year) pages.push(`${n} (${year} ${suffix})`);
    pages.push(n);
    if(year) pages.push(`${n} (${year} film)`);
  }
  for(const page of [...new Set(pages)]){
    try{
      const r=await fetchTimeout("https://en.wikipedia.org/w/api.php?action=parse&prop=wikitext&format=json&formatversion=2&page="+encodeURIComponent(page),
        {headers:{"User-Agent":"MMZ/1.0 (movie app; cast lookup)"}},7000);
      if(!r.ok) continue;
      const j=await r.json().catch(()=>null);
      const wt=j?.parse?.wikitext||"";
      if(!wt) continue;
      const chars=parseWikiCast(wt);
      if(!chars.size) continue;
      const overlap=cast.filter(p=>chars.has(normU(p.name))).length;
      if(overlap<2) continue;
      const years=[...wt.slice(0,6000).matchAll(/\b(19\d{2}|20\d{2})\b/g)].map(x=>Number(x[1]));
      if(year&&years.length&&!years.some(y=>Math.abs(y-year)<=1)) continue;
      return chars;
    }catch{}
  }
  return null;
}

/* 2026-12-26 (Ahmad, Mission: Impossible II): a work with sequels/
   prequels gets its franchise installments BEFORE similar titles,
   and similar means closest to THIS work — never closest to the
   user's taste. Sources, each for what it actually knows:
   Wikidata P179 (part of series) + P155/P156 (follows/followed by)
   for the franchise chain, AniList relations for anime, and IMDb
   moreLikeThisTitles (its own closeness order) / AniList
   recommendations for similar. Franchise members are enriched
   from IMDb by id (poster/rating/genres/date); order is release
   chronology. Similar keeps source closeness order verbatim. */
export function parseWikidataFranchise(bindings){
  const byItem=new Map(); let franchiseName=null,seriesType=null,currentQid=null,prevQid=null,nextQid=null,basedOnQid=null,derivedQids=new Set();
  const qid=u=>String(u||"").match(/entity\/(Q\d+)$/)?.[1]||null;
  for(const b of bindings||[]){
    const item=qid(b?.item?.value); if(!item) continue;
    currentQid=currentQid||qid(b?.work?.value);
    prevQid=prevQid||qid(b?.prev?.value);
    nextQid=nextQid||qid(b?.next?.value);
    basedOnQid=basedOnQid||qid(b?.basedOn?.value);
    if(b?.derived?.value) derivedQids.add(qid(b.derived.value));
    franchiseName=franchiseName||b?.seriesLabel?.value||null;
    seriesType=seriesType||b?.seriesTypeLabel?.value||null;
    const date=String(b?.date?.value||"").slice(0,10)||null;
    const prev=byItem.get(item);
    const imdb=/^tt\d+$/.test(b?.imdb?.value||"")?b.imdb.value:null;
    if(!prev||(date&&(!prev.releaseDate||date<prev.releaseDate)))
      byItem.set(item,{qid:item,title:b?.itemLabel?.value||"",releaseDate:date,
        year:date?Number(date.slice(0,4)):null,imdbId:imdb||prev?.imdbId||null});
    else if(imdb&&!prev.imdbId) prev.imdbId=imdb;
  }
  const items=[...byItem.values()].filter(x=>x.title&&!/^Q\d+$/.test(x.title))
    .map(x=>({...x,current:x.qid===currentQid,
      relation:x.qid===currentQid?"current":x.qid===basedOnQid?"original":derivedQids.has(x.qid)?"remake":x.qid===prevQid?"prequel":x.qid===nextQid?"sequel":"franchise",
      scopeHint:x.qid===basedOnQid||derivedQids.has(x.qid)?"relatedWorks":null}))
    .sort((a,b)=>String(a.releaseDate||"9999").localeCompare(String(b.releaseDate||"9999"))
      ||(a.year||9999)-(b.year||9999)||a.title.localeCompare(b.title));
  return {franchiseName,seriesType,items};
}
/* v363 franchise linking (Ahmad: «هل فعلا الربط شغال في
   الافلام المتسلسه يسبقه ويليه»): live /related took ~12.6s
   and returned failedSources:["wikidata"] for Oldboy/Dune/
   Harry Potter/Hobbit/Evangelion — WDQS hit the 12s timeout,
   the throw skipped the API fallback entirely, and only TMDB
   collection saved some chains (Oldboy/Evangelion got none).
   WDQS now gets a short race only; 429 sets an isolate cooldown
   honouring Retry-After; ANY WDQS failure/empty falls back to
   the Wikidata API chain, and vice versa. */
let wdqsCooldownUntil=0;
export function parseRetryAfterMs(value,now=Date.now()){
  const raw=String(value||"").trim(); if(!raw) return 60e3;
  const secs=Number(raw);
  const ms=Number.isFinite(secs)?secs*1000:Date.parse(raw)-now;
  return Math.min(15*60e3,Math.max(60e3,Number.isFinite(ms)?ms:60e3));
}
async function wikidataFranchise(tt){
  if(Date.now()<wdqsCooldownUntil) throw new Error("wdqs-cooldown");
  const query=`SELECT ?work ?item ?itemLabel ?seriesLabel ?seriesTypeLabel ?date ?imdb ?prev ?next ?basedOn ?derived WHERE {
    ?work wdt:P345 "${tt}".
    { ?work wdt:P179 ?series. ?series wdt:P527 ?work. ?series wdt:P527 ?item. }
    UNION { ?series wdt:P527 ?work. ?series wdt:P527 ?item. }
    UNION { ?work wdt:P361 ?series. ?series wdt:P527 ?work. ?series wdt:P527 ?item. }
    UNION { ?work wdt:P155 ?item. }
    UNION { ?work wdt:P156 ?item. }
    UNION { ?item wdt:P155 ?work. }
    UNION { ?item wdt:P156 ?work. }
    UNION { ?work wdt:P144 ?item. }
    UNION { ?item wdt:P144 ?work. }
    UNION { BIND(?work AS ?item) }
    OPTIONAL { ?work wdt:P179 ?series. }
    OPTIONAL { ?item wdt:P577 ?date. }
    OPTIONAL { ?item wdt:P345 ?imdb. }
    OPTIONAL { ?work wdt:P155 ?prev. }
    OPTIONAL { ?work wdt:P144 ?basedOn. }
    OPTIONAL { ?derived wdt:P144 ?work. }
    OPTIONAL { ?series wdt:P31 ?seriesType. }
    OPTIONAL { ?work wdt:P156 ?next. }
    SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
  } LIMIT 160`;
  const r=await fetchTimeout("https://query.wikidata.org/sparql?format=json&query="+encodeURIComponent(query),
    {headers:{"User-Agent":"MMZ/1.0 (movie app; franchise lookup)",Accept:"application/sparql-results+json"}},3500);
  if(r.status===429){
    wdqsCooldownUntil=Date.now()+parseRetryAfterMs(r.headers.get("retry-after"));
    throw new Error("wdqs-429");
  }
  if(!r.ok) throw new Error("wdqs-http-"+r.status);
  const j=await r.json().catch(()=>null);
  if(!j?.results?.bindings) throw new Error("wdqs-parse");
  return parseWikidataFranchise(j.results.bindings);
}

/* Wikidata API fallback: find the work by exact IMDb id claim
   (P345) among title-search candidates, then walk stated
   relations only — follows/followed-by (P155/P156, direct or
   P179 qualifiers), based-on (P144), and trilogy/series parts:
   the work's P179/P361 series entity whose P527 has-part list
   actually contains the work (Oldboy -> The Vengeance Trilogy
   P527 = Sympathy for Mr. Vengeance/Oldboy/Lady Vengeance).
   A P179 list entity without P527 parts (BBC 100 Greatest
   Films) is never treated as a franchise. Bounded: <=40
   entities, <=3 series, batched wbgetentities. */
let wdApiCooldownUntil=0;
const wdApi=async params=>{
  if(Date.now()<wdApiCooldownUntil) throw new Error("wikidata-api-cooldown");
  const r=await fetchTimeout("https://www.wikidata.org/w/api.php?format=json&"+new URLSearchParams(params),
    {headers:{"User-Agent":"MMZ/1.0 (movie app; franchise lookup)"}},6000);
  if(r.status===429){ wdApiCooldownUntil=Date.now()+parseRetryAfterMs(r.headers.get("retry-after"));
    throw new Error("wikidata-api-429"); }
  if(!r.ok) throw new Error("wikidata-api-http-"+r.status);
  const j=await r.json().catch(()=>null);
  if(!j||j.error) throw new Error("wikidata-api-parse");
  return j;
};
const wdClaimIds=(ent,prop)=>{
  const out=[];
  for(const c of ent?.claims?.[prop]||[]){
    const v=c?.mainsnak?.datavalue?.value?.id; if(v&&!out.includes(v)) out.push(v);
  }
  return out;
};
const wdQualifierIds=(ent,prop,qual)=>{
  const out=[];
  for(const c of ent?.claims?.[prop]||[])
    for(const q of c?.qualifiers?.[qual]||[]){
      const v=q?.datavalue?.value?.id; if(v&&!out.includes(v)) out.push(v);
    }
  return out;
};
export function parseWikidataEntity(qid,ent){
  const imdb=(ent?.claims?.P345||[]).map(c=>c?.mainsnak?.datavalue?.value).find(v=>/^tt\d+$/.test(v||""))||null;
  const dates=(ent?.claims?.P577||[]).map(c=>String(c?.mainsnak?.datavalue?.value?.time||"").replace(/^\+/,"").slice(0,10))
    .filter(d=>/^\d{4}-\d{2}-\d{2}$/.test(d)).sort();
  const seriesIds=[...wdClaimIds(ent,"P179"),...wdClaimIds(ent,"P361")];
  return {qid,title:ent?.labels?.en?.value||ent?.labels?.mul?.value||Object.values(ent?.labels||{})[0]?.value||"",imdbId:imdb,
    releaseDate:dates[0]||null,year:dates[0]?Number(dates[0].slice(0,4)):null,
    prev:[...wdClaimIds(ent,"P155"),...wdQualifierIds(ent,"P179","P155")],
    next:[...wdClaimIds(ent,"P156"),...wdQualifierIds(ent,"P179","P156")],
    basedOn:wdClaimIds(ent,"P144"),types:wdClaimIds(ent,"P31"),
    series:seriesIds[0]||null,seriesIds,parts:wdClaimIds(ent,"P527")};
}
export async function wikidataChain(title,year,tt){
  if(!title&&!tt) return {franchiseName:null,items:[]};
  const getEnts=async ids=>{
    const uniq=[...new Set(ids)].filter(Boolean).slice(0,50);
    if(!uniq.length) return {};
    const j=await wdApi({action:"wbgetentities",ids:uniq.join("|"),props:"claims|labels",languages:"en|mul"});
    return j?.entities||{};
  };
  /* Exact IMDb identity first (haswbstatement:P345): title search
     top-10 missed Dune (2021) entirely among novel/remakes. */
  let entities={}, startId=null, candIds=[];
  if(tt){
    const exact=await wdApi({action:"query",list:"search",
      srsearch:`haswbstatement:P345=${tt}`,srlimit:"5"});
    candIds=(exact?.query?.search||[]).map(x=>x.title).filter(x=>/^Q\d+$/.test(x||""));
    if(candIds.length){
      entities=await getEnts(candIds);
      startId=candIds.find(id=>parseWikidataEntity(id,entities[id]).imdbId===tt)||null;
    }
  }
  if(!startId&&title){
    const search=await wdApi({action:"wbsearchentities",search:title,language:"en",type:"item",limit:"10"});
    candIds=(search?.search||[]).map(x=>x.id).filter(Boolean);
    if(candIds.length){
      entities={...entities,...await getEnts(candIds)};
      startId=candIds.find(id=>parseWikidataEntity(id,entities[id]).imdbId===tt)||null;
    }
  }
  if(!startId) return {franchiseName:null,items:[]}; /* exact IMDb proof or nothing */
  const seen=new Map([[startId,parseWikidataEntity(startId,entities[startId])]]);
  const start=seen.get(startId);
  let franchiseName=null, seriesType=null;
  /* Series parts first: one P527 batch carries the whole
     trilogy/series, instead of walking prev/next hop by hop. */
  const seriesCandidates=[...(start.seriesIds||[])].slice(0,3);
  if(seriesCandidates.length){
    const seriesEnts=await getEnts(seriesCandidates);
    entities={...entities,...seriesEnts};
    for(const sid of seriesCandidates){
      const sent=seriesEnts[sid]; if(!sent) continue;
      const parts=wdClaimIds(sent,"P527");
      if(!parts.includes(startId)||parts.length<2||parts.length>40) continue;
      franchiseName=franchiseName||sent.labels?.en?.value||sent.labels?.mul?.value||null;
      seriesType=seriesType||parseWikidataEntity(sid,sent).types.join(",")||null;
      const partIds=parts.filter(id=>!seen.has(id)).slice(0,40-seen.size);
      if(partIds.length){
        const partEnts=await getEnts(partIds);
        entities={...entities,...partEnts};
        for(const id of partIds) if(partEnts[id]) seen.set(id,parseWikidataEntity(id,partEnts[id]));
      }
    }
  }
  /* Same-title franchise entity fallback (P527 contains work)
     only when series parts gave nothing. */
  if(seen.size<2&&title){
    const search=await wdApi({action:"wbsearchentities",search:title,language:"en",type:"item",limit:"10"});
    const ids=(search?.search||[]).map(x=>x.id).filter(id=>id&&id!==startId);
    if(ids.length){
      const candEnts=await getEnts(ids);
      entities={...entities,...candEnts};
      const franchiseEnt=ids.find(id=>wdClaimIds(candEnts[id],"P527").includes(startId));
      if(franchiseEnt){
        const parts=wdClaimIds(candEnts[franchiseEnt],"P527").slice(0,40);
        franchiseName=franchiseName||candEnts[franchiseEnt].labels?.en?.value
          ||candEnts[franchiseEnt].labels?.mul?.value||null;
        const partIds=parts.filter(id=>!seen.has(id));
        if(partIds.length){
          const partEnts=await getEnts(partIds);
          entities={...entities,...partEnts};
          for(const id of partIds) if(partEnts[id]) seen.set(id,parseWikidataEntity(id,partEnts[id]));
        }
      }
    }
  }
  /* Prev/next walk for whatever series parts did not carry. */
  const queue=[];
  const enqueue=id=>{ if(id&&!seen.has(id)&&!queue.includes(id)&&seen.size+queue.length<40) queue.push(id); };
  for(const hop of [...start.prev,...start.next,...(start.basedOn||[])]) enqueue(hop);
  while(queue.length&&seen.size<40){
    const batch=queue.splice(0,10).filter(id=>!seen.has(id));
    if(!batch.length) break;
    const missing=batch.filter(id=>!entities[id]);
    if(missing.length) entities={...entities,...await getEnts(missing)};
    for(const id of batch){
      if(seen.has(id)||!entities[id]) continue;
      const parsed=parseWikidataEntity(id,entities[id]);
      seen.set(id,parsed);
      for(const hop of [...parsed.prev,...parsed.next]) enqueue(hop);
    }
  }
  if(!franchiseName&&start.series){
    const se=entities[start.series]?{[start.series]:entities[start.series]}:await getEnts([start.series]);
    franchiseName=se[start.series]?.labels?.en?.value||se[start.series]?.labels?.mul?.value||null;
  }
  const items=[...seen.values()].filter(x=>x.title).map(x=>({...x,
    current:x.qid===startId,
    relation:x.qid===startId?"current":(start.basedOn||[]).includes(x.qid)?"original":start.prev.includes(x.qid)?"prequel":start.next.includes(x.qid)?"sequel":"franchise",
    scopeHint:(start.basedOn||[]).includes(x.qid)?"relatedWorks":null,
    storyPrev:x.prev||[],storyNext:x.next||[]}))
    .sort((a,b)=>String(a.releaseDate||"9999").localeCompare(String(b.releaseDate||"9999"))
      ||(a.year||9999)-(b.year||9999)||a.title.localeCompare(b.title));
  return {franchiseName,seriesType,items};
}
/* Short race: WDQS gets 1.2s head start; if it has not answered
   with real installments, the API chain starts beside it and
   the first chain with other parts wins. A failure/empty on
   either side never hides the other; both failing is honest
   partial, both honestly empty is complete. */
export async function wikidataRelated(title,year,tt,deps={}){
  const wdqs=deps.wdqs||(()=>wikidataFranchise(tt));
  const api=deps.api||(()=>wikidataChain(title,year,tt));
  const headStartMs=deps.headStartMs??1200;
  const wrap=fn=>Promise.resolve().then(fn)
    .then(v=>({ok:true,value:v||{franchiseName:null,items:[]}}))
    .catch(e=>({ok:false,error:e,value:{franchiseName:null,items:[]}}));
  const hasOther=r=>r.ok&&(r.value.items||[]).some(x=>!x.current);
  const first=wrap(wdqs);
  const early=await Promise.race([first,
    new Promise(r=>setTimeout(()=>r(null),headStartMs))]);
  if(early&&hasOther(early)) return {...early.value,failed:false};
  const second=wrap(api);
  const pending=new Map([[first,"wdqs"],[second,"api"]]);
  let failed=false, honestEmpty=null;
  while(pending.size){
    const settled=await Promise.race([...pending.keys()].map(p=>p.then(r=>[p,r])));
    pending.delete(settled[0]);
    const r=settled[1];
    if(hasOther(r)) return {...r.value,failed:false};
    if(!r.ok) failed=true; else honestEmpty=r.value;
  }
  return {...(honestEmpty||{franchiseName:null,items:[]}),failed};
}

const ANI_REL_AR={SEQUEL:"sequel",PREQUEL:"prequel",SIDE_STORY:"side",SPIN_OFF:"spinoff",PARENT:"parent"};
const ANI_REL_FIELDS=`id title{english romaji} synonyms seasonYear format
  relations{edges{relationType node{id title{english romaji} seasonYear format coverImage{extraLarge large} genres averageScore popularity startDate{year month day} status}}}
  recommendations(sort:RATING_DESC,perPage:60){nodes{rating mediaRecommendation{id title{english romaji} seasonYear format coverImage{extraLarge large} genres averageScore popularity startDate{year month day} status}}}`;
/* v363: AniList identity first. The client now passes the known
   AniList id; without it, search returns up to 10 candidates and
   only an exact title+year match is accepted (Media(search:)
   single-hit picked a different season/film for AoT S2 and
   Evangelion, exact-title check then silently dropped it).
   No exact candidate / GraphQL failure = failed source, never
   silent empty. */
export function pickAnilistCandidate(candidates,names,year){
  const wanted=(names||[]).filter(Boolean).map(normU);
  const exact=(candidates||[]).filter(m=>{
    const all=[m.title?.english,m.title?.romaji,...(m.synonyms||[])].filter(Boolean).map(normU);
    return all.some(n=>wanted.includes(n))
      &&(!year||!m.seasonYear||Math.abs(m.seasonYear-year)<=1);
  });
  if(!exact.length) return null;
  if(exact.length===1) return exact[0];
  const sameYear=exact.filter(m=>year&&m.seasonYear===year);
  return sameYear.length===1?sameYear[0]:null; /* ambiguous: fill nothing */
}
async function anilistRelated(title,year,alt,anilistId){
  const names=[...new Set([title,alt].filter(Boolean))];
  let m=null;
  if(anilistId){
    const data=await anilistGql(`query($id:Int){Media(id:$id,type:ANIME){${ANI_REL_FIELDS}}}`,{id:anilistId});
    m=data?.Media||null;
    if(!m) return {franchise:[],similar:[],failed:true};
  }else{
    for(const name of names){
      const data=await anilistGql(
        `query($s:String){Page(page:1,perPage:10){media(search:$s,type:ANIME,sort:SEARCH_MATCH){${ANI_REL_FIELDS}}}}`,
        {s:name});
      if(!data) return {franchise:[],similar:[],failed:true};
      m=pickAnilistCandidate(data?.Page?.media||[],names,year);
      if(m) break;
    }
    if(!m) return {franchise:[],similar:[],failed:true};
  }
  const map=(n,extra={})=>n?.id?{anilistId:n.id,title:n.title?.english||n.title?.romaji||"",originalTitle:n.title?.romaji&&n.title.romaji!==n.title?.english?n.title.romaji:null,englishTitle:n.title?.english||null,akaTitles:n.title?.romaji&&n.title.romaji!==n.title?.english?[n.title.romaji]:[],
    year:n.seasonYear||n.startDate?.year||null,type:"anime",format:n.format||null,kind:n.format==="MOVIE"?"movie":"series",
    releaseDate:n.startDate?.year&&n.startDate?.month&&n.startDate?.day
      ?`${n.startDate.year}-${String(n.startDate.month).padStart(2,"0")}-${String(n.startDate.day).padStart(2,"0")}`:null,
    poster:n.coverImage?.extraLarge||n.coverImage?.large||null,genres:n.genres||[],
    imdbRating:null,votes:null,anilistScore:n.averageScore??null,
    anilistPopularity:n.popularity??null,...extra}:null;
  const franchise=[map(m,{relation:"current",current:true}),
    ...(m.relations?.edges||[])
    .filter(e=>ANI_REL_AR[e.relationType])
    .map(e=>map(e.node,{relation:ANI_REL_AR[e.relationType]}))].filter(x=>x?.title);
  const similar=(m.recommendations?.nodes||[])
    .map(n=>map(n.mediaRecommendation,{relation:"similar",closeness:n.rating||0})).filter(x=>x?.title);
  return {franchise,similar,failed:false};
}

/* Similar quality (Ahmad 2026-12-28, Cliff Booth): IMDb
   moreLikeThis order alone — and the client's genre-count local
   fallback — put RRR/Sholay in front of a US black-comedy crime
   film because generic Action+Drama/Crime counted as kinship.
   Similar is now scored by closeness to the WORK itself: shared
   director/writer/star, specific-genre combination (crime+comedy
   outweighs action+drama), country/language, type and era, with
   source closeness as one signal and fame only a tiebreak.
   Weak filler is gated out rather than shown. */
const SIM_GENRE_W={drama:1,action:1.2,adventure:1.4,comedy:2.2,crime:2.4,
  thriller:2.2,mystery:2.4,horror:2.6,romance:2,"sci-fi":2.2,fantasy:2.2,
  animation:2.6,western:2.8,war:2.4,history:2,biography:2,family:2,
  musical:2.4,sport:2.4,documentary:2.8,psychological:2.6,political:2.4,
  "film-noir":2.6,short:1.6,news:2,talk:2,"game-show":2,"reality-tv":2};
const simGenreKey=g=>String(g||"").toLowerCase().trim().replace(/\s+/g,"-");
const simGenresOf=x=>[...new Set((x?.genres||[]).map(simGenreKey).filter(Boolean))];
function peopleOfTitle(t){
  const out={directors:[],writers:[],stars:[]};
  for(const grp of t?.principalCredits||[]){
    const cat=String(grp?.category?.text||"").toLowerCase();
    const role=/director|creator/.test(cat)?"directors"
      :/writer/.test(cat)?"writers":/star|cast/.test(cat)?"stars":null;
    if(!role) continue;
    for(const c of grp.credits||[]){
      const id=c?.name?.id, name=c?.name?.nameText?.text;
      if(id&&name&&!out[role].some(p=>p.id===id)) out[role].push({id,name});
    }
  }
  return out;
}
export function rankSimilarCandidates(anchor,candidates){
  if(!anchor||!Array.isArray(candidates)) return [];
  const aG=simGenresOf(anchor), aSet=new Set(aG);
  const aW=aG.reduce((n,g)=>n+(SIM_GENRE_W[g]||1.6),0);
  const aPeople=anchor.people||{directors:[],writers:[],stars:[]};
  const aCountries=new Set(anchor.countries||[]), aLangs=new Set(anchor.languages||[]);
  const scored=[];
  for(const cand of candidates){
    if(!cand?.title) continue;
    const cG=simGenresOf(cand), shared=cG.filter(g=>aSet.has(g));
    const sharedW=shared.reduce((n,g)=>n+(SIM_GENRE_W[g]||1.6),0);
    const unionW=aW+cG.reduce((n,g)=>n+(aSet.has(g)?0:(SIM_GENRE_W[g]||1.6)),0);
    let score=(unionW?sharedW/unionW:0)*45;
    /* exact specific combination is the work's fingerprint */
    const specific=shared.filter(g=>(SIM_GENRE_W[g]||0)>=2);
    if(specific.length>=2) score+=10;
    if(aSet.has("crime")&&aSet.has("comedy")&&shared.includes("crime")&&shared.includes("comedy")) score+=8;
    const why=[];
    const cPeople=cand.people||{directors:[],writers:[],stars:[]};
    const sharedPeople=(role,label,points,cap)=>{
      const hits=(cPeople[role]||[]).filter(p=>(aPeople[role]||[]).some(q=>q.id===p.id));
      if(hits.length){ score+=Math.min(cap,points*hits.length);
        why.push({kind:label,name:hits[0].name}); }
      return hits.length;
    };
    const nDir=sharedPeople("directors","director",28,42);
    const nWri=sharedPeople("writers","writer",24,36);
    const nStar=sharedPeople("stars","star",10,20);
    /* a writer who directed the candidate (or vice versa) is kin too */
    let cross=null;
    if(!nDir&&!nWri){
      cross=[...(cPeople.directors||[]),...(cPeople.writers||[])]
        .find(p=>[...(aPeople.directors||[]),...(aPeople.writers||[])].some(q=>q.id===p.id))||null;
      if(cross){ score+=20; why.push({kind:"creator",name:cross.name}); }
    }
    /* Form is part of the work's fingerprint, not a soft penalty
       (Ahmad 2026-12-28, The Big Bad Fox: Bluey the series and
       Paddington 2 live-action headed an animated film's similar
       row on generic family/comedy overlap). A film's similar
       titles are films, a series' are series; animation parity
       and documentary/short/reality form must match — only a
       shared director/writer may cross the animation/form line,
       never the film/series line. Anime kinship is its own
       medium: an anime anchor takes anime or animated works, and
       an anime work may answer an animated anchor. */
    const aType0=anchor.type==="tv"?"series":anchor.type;
    const cType0=cand.type==="tv"?"series":cand.type;
    const mediumOk=!aType0||!cType0
      ||(aType0==="anime"?(cType0==="anime"||cG.includes("animation"))
        :cType0==="anime"?aSet.has("animation")
        :aType0===cType0);
    if(!mediumOk) continue;
    const creatorKin=nDir>0||nWri>0||!!cross;
    if(aSet.has("animation")!==cG.includes("animation")&&!creatorKin) continue;
    if(["documentary","short","news","talk","game-show","reality-tv"]
        .some(g=>aSet.has(g)!==cG.includes(g))&&!creatorKin) continue;
    const cCountries=cand.countries||[], cLangs=cand.languages||[];
    const sameCountry=cCountries.some(c=>aCountries.has(c));
    const sameLang=cLangs.some(l=>aLangs.has(l));
    if(sameCountry) score+=7;
    if(sameLang) score+=7;
    /* different national cinema AND language must earn its place
       with real kinship — never generic genre overlap alone */
    if(aCountries.size&&cCountries.length&&!sameCountry
       &&aLangs.size&&cLangs.length&&!sameLang) score-=18;
    if(aType0&&cType0&&aType0===cType0) score+=6;
    if(anchor.year&&cand.year)
      score+=Math.max(-8,6-Math.abs(anchor.year-cand.year)/12);
    /* blockers: epic/history/war/adventure dressing the anchor
       does not have, above all on a comedy-led work */
    for(const g of ["history","war","adventure","fantasy","western"])
      if(cG.includes(g)&&!aSet.has(g)) score-=5;
    if(aSet.has("comedy")&&!cG.includes("comedy")
       &&(cG.includes("action")||cG.includes("history")||cG.includes("war"))) score-=12;
    if(aSet.has("animation")!==cG.includes("animation")) score-=10;
    score+=Math.min(35,Math.max(0,cand.closeness||0))*0.35;
    if(cand.anilist) score+=12; /* AniList recommendation = anime kinship */
    score+=Math.min(5,Math.log10((cand.votes||0)+10)); /* fame tiebreak only */
    if(shared.length) why.push({kind:"genres",genres:shared});
    if(sameCountry||sameLang) why.push({kind:"origin"});
    const {_people,_closeness,people,closeness,anilist,...pub}=cand;
    scored.push({...pub,similarScore:Math.round(score*10)/10,
      similarWhy:why.slice(0,3),_strong:score>=30||nDir>0||nWri>0,
      _fillOk:specific.length>=1||nDir>0||nWri>0||nStar>0});
  }
  scored.sort((a,b)=>b.similarScore-a.similarScore);
  const strong=scored.filter(x=>x._strong);
  const fill=scored.filter(x=>!x._strong&&x._fillOk&&x.similarScore>=20);
  /* Return a deep reserve, not only the 12 shown: the client
     excludes watched/rated/watchlist/not-for-me AFTER ranking, so
     a raw top-24 can starve the row when most closest works are
     already known. Closeness order is unchanged. */
  const out=[...strong,...fill].slice(0,60);
  for(const x of out){ delete x._strong; delete x._fillOk; }
  return out;
}
/* Creator/star filmography candidates when the source list is
   thin or weak (new titles): same director/writer/lead, same
   type, real released work, at least one shared genre. */
async function filmographyCandidates(anchor,excludeIds){
  const people=anchor?.people||{};
  const picks=[
    ...(people.directors||[]).slice(0,1).map(p=>({...p,role:"directors",cats:["Director"]})),
    ...(people.writers||[]).slice(0,1).map(p=>({...p,role:"writers",cats:["Writer"]})),
    ...(people.stars||[]).slice(0,2).map(p=>({...p,role:"stars",cats:["Actor","Actress"]})),
  ];
  if(!picks.length) return [];
  const aG=new Set(simGenresOf(anchor));
  const lists=await Promise.all(picks.map(async pick=>{
    const data=await graphql(`query($id:ID!){name(id:$id){credits(first:250){edges{node{category{text} title{${REL_FIELDS}}}}}}}`,{id:pick.id},"US",9000).catch(()=>null);
    const out=[];
    for(const e of data?.name?.credits?.edges||[]){
      const node=e?.node, t=node?.title;
      if(!t?.id||excludeIds.has(t.id)) continue;
      if(!pick.cats.includes(node.category?.text)) continue;
      const m=mapReleaseTitle(t);
      if(!m||m.type!==anchor.type) continue;
      if(m.stage&&m.stage!=="released") continue;
      if(!simGenresOf(m).some(g=>aG.has(g))) continue;
      out.push({...m,people:{directors:[],writers:[],stars:[],[pick.role]:[{id:pick.id,name:pick.name}]},
        closeness:30});
    }
    return out;
  }));
  const byId=new Map();
  for(const m of lists.flat()){
    const prev=byId.get(m.imdbId);
    if(!prev){ byId.set(m.imdbId,m); continue; }
    for(const role of ["directors","writers","stars"])
      for(const p of m.people[role])
        if(!prev.people[role].some(q=>q.id===p.id)) prev.people[role].push(p);
  }
  return [...byId.values()];
}
/* v360 (Ahmad 14:08): sequel/prequel parts must never hide in
   work context. TMDB collection (identity by exact IMDb id via
   /find) is a third franchise source beside Wikidata/AniList, so
   a chain Wikidata misses still renders complete and ordered.
   Relation is release-order position vs the current part only —
   story chronology is never claimed from release order. */
export function tmdbCollectionParts(collection,currentTmdbId){
  const parts=(collection?.parts||[]).filter(x=>x?.id&&(x.title||x.name))
    .map(x=>({tmdbId:x.id,title:x.title||x.name,
      year:Number(String(x.release_date||"").slice(0,4))||null,
      releaseDate:x.release_date||null,type:"movie",
      poster:x.poster_path?`https://image.tmdb.org/t/p/w500${x.poster_path}`:null,
      genres:[],imdbRating:null,votes:null,current:x.id===currentTmdbId}))
    .sort((a,b)=>String(a.releaseDate||"9999").localeCompare(String(b.releaseDate||"9999"))
      ||a.title.localeCompare(b.title));
  const at=parts.findIndex(x=>x.current);
  const stem=_scopeStem(collection?.name||"");
  return parts.map((x,i)=>({...x,relation:x.current?"current"
    :/\bpresents\s*:/i.test(x.title)||(stem&&!normU(x.title).includes(stem.split(" ")[0])&&/\s&\s/.test(x.title))?"spinoff"
    :at>=0&&i===at-1?"prequel":at>=0&&i===at+1?"sequel":"franchise"}));
}
async function tmdbCollection(tt,env){
  if(!tt||!env?.TMDB_API_KEY) return {franchiseName:null,items:[]};
  const found=await tmdbJson(`/find/${tt}?external_source=imdb_id&language=en-US`,env).catch(()=>null);
  const hit=(found?.movie_results||[])[0];
  if(!hit?.id) return {franchiseName:null,items:[]};
  const detail=await tmdbJson(`/movie/${hit.id}?language=en-US`,env).catch(()=>null);
  const colId=detail?.belongs_to_collection?.id;
  if(!colId) return {franchiseName:null,items:[]};
  const collection=await tmdbJson(`/collection/${colId}?language=en-US`,env).catch(()=>null);
  const items=tmdbCollectionParts(collection,hit.id);
  /* v363: TMDB parts carried no IMDb identity, so merge/similar
     exclusion/watched state fell back to title+year alone.
     Bounded external_ids enrichment: <=20 parts, 4 at a time,
     current part is the known tt; failure keeps the part. */
  for(const x of items) if(x.current) x.imdbId=tt;
  const atIdx=items.findIndex(x=>x.current);
  const needIds=items.filter(x=>!x.imdbId)
    .sort((a,b)=>Math.abs(items.indexOf(a)-atIdx)-Math.abs(items.indexOf(b)-atIdx)).slice(0,20);
  await mapLimit(needIds,4,async x=>{
    const ext=await tmdbJson(`/movie/${x.tmdbId}/external_ids`,env).catch(()=>null);
    if(/^tt\d+$/.test(ext?.imdb_id||"")) x.imdbId=ext.imdb_id;
  });
  return {franchiseName:collection?.name||detail.belongs_to_collection.name||null,items};
}
/* Identity-first franchise merge: IMDb/AniList/TMDB id beats
   title+year, so the same installment from Wikidata, AniList
   and TMDB is one card with the strongest proven relation. */
export function mergeFranchiseItems(base,extra){
  const out=[...(base||[])];
  const keysOf=x=>[x.imdbId?"imdb:"+x.imdbId:null,
    x.anilistId?"anilist:"+x.anilistId:null,
    x.tmdbId?"tmdb:"+x.tmdbId:null,
    normU(x.title)+"|"+(x.year||"")].filter(Boolean);
  const index=new Map();
  for(const x of out) for(const k of keysOf(x)) if(!index.has(k)) index.set(k,x);
  for(const x of extra||[]){
    const prev=keysOf(x).map(k=>index.get(k)).find(Boolean);
    if(!prev){ out.push(x); for(const k of keysOf(x)) index.set(k,x); continue; }
    if((prev.relation==="franchise"||!prev.relation)&&x.relation&&x.relation!=="franchise") prev.relation=x.relation;
    if(x.current){ prev.current=true; prev.relation="current"; }
    for(const f of ["imdbId","anilistId","tmdbId","poster","releaseDate","year","originalTitle","englishTitle"])
      if(!prev[f]&&x[f]) prev[f]=x[f];
    if(!prev.genres?.length&&x.genres?.length) prev.genres=x.genres;
    for(const k of keysOf(prev)) index.set(k,prev);
  }
  return out;
}
/* Order annotation shared by every franchise source: position in
   release chronology + relative side vs the current part. */
export function annotateFranchiseOrder(franchise){
  const at=franchise.findIndex(x=>x.current);
  return franchise.map((x,i)=>({...x,orderIndex:i+1,orderTotal:franchise.length,
    relative:x.current?"current":at<0?null:i<at?"before":"after"}));
}
/* v364 semantic scopes (Ahmad «اللي تشوفه انسب», no lag/problems):
   one flat franchise list mixed subseries, shared universe, studio
   catalog and remake/original, then cached a confident wrong list
   for 7 days (Marvel Iron Man/Cap/Thor, Lion King Disney canon).
   Scopes are now explicit: series (clean subseries) / universe /
   relatedWorks (spin-off, side, parent, original, remake) /
   similar (discovery only). Catalog/canon/phase entities are
   rejected, P144 is original/remake never prequel, and each scope
   gets at most one immediate predecessor and one successor. */
export function classifyRelatedScope(name,seriesType,items,currentTitle){
  const n=String(name||"").toLowerCase(), t=String(seriesType||"").toLowerCase();
  if(/\b(canon|catalog|catalogue|list of|greatest films|animated classics|filmography)\b/.test(n)
    ||/\bphase\s+(one|two|three|four|five|six|\d+)\b/.test(n)
    ||/disney.*(canon|animated)/.test(n)) return "catalog";
  if(/cinematic universe|shared universe|\buniverse\b|wizarding world|middle-earth|monsterverse/.test(n)
    ||/fictional universe|media franchise/.test(t)&&/universe|world/.test(n)) return "universe";
  return "series";
}
export function slimRelatedItem(x){
  if(!x?.title) return null;
  const keep=["title","originalTitle","englishTitle","year","type","kind","format","releaseDate","stage","poster","posterBand","posterBlur","genres","imdbRating","votes","imdbId","anilistId","tmdbId","qid","relation","current","orderIndex","orderTotal","relative","storyRelation","scope","similarScore","similarWhy","anilistScore"];
  const out={}; for(const k of keep) if(x[k]!=null) out[k]=x[k];
  if(Array.isArray(x.akaTitles)&&x.akaTitles.length) out.akaTitles=x.akaTitles.slice(0,2);
  if(Array.isArray(x.genres)) out.genres=x.genres.slice(0,6);
  return out;
}
const _scopeStem=s=>normU(String(s||"").replace(/\b(collection|trilogy|series|franchise|films?|movies?)\b/gi,"")).trim();
export function normalizeScopeRelations(items,scope){
  const sorted=[...(items||[])].filter(x=>x?.title)
    .sort((a,b)=>String(a.releaseDate||((a.year||9999)+"-99-99")).localeCompare(String(b.releaseDate||((b.year||9999)+"-99-99")))
      ||a.title.localeCompare(b.title));
  const at=sorted.findIndex(x=>x.current);
  return sorted.map((x,i)=>{
    let relation=x.relation||"franchise";
    if(x.current) relation="current";
    else if(scope==="universe") relation="universe";
    else if(scope==="series"){
      if(at>=0&&i===at-1&&!["spinoff","side","original","remake"].includes(relation)) relation="prequel";
      else if(at>=0&&i===at+1&&!["spinoff","side","original","remake"].includes(relation)) relation="sequel";
      else if(relation==="prequel"||relation==="sequel") relation="franchise";
    }
    return {...x,relation,scope,orderIndex:i+1,orderTotal:sorted.length,
      relative:x.current?"current":at<0?null:i<at?"before":"after"};
  });
}
export function annotateStoryRelations(items){
  const list=(items||[]).map(x=>({...x}));
  const byQid=new Map(list.filter(x=>x.qid).map(x=>[x.qid,x]));
  const current=list.find(x=>x.current); if(!current) return list;
  const edges=new Map(); /* qid -> qids that follow it in story */
  const add=(a,b)=>{ if(a&&b&&a!==b){ if(!edges.has(a))edges.set(a,new Set()); edges.get(a).add(b); } };
  for(const x of list){
    for(const p of x.storyPrev||[]) add(p,x.qid);
    for(const n of x.storyNext||[]) add(x.qid,n);
    if(x.relation==="prequel"&&x.qid&&current.qid) add(x.qid,current.qid);
    if(x.relation==="sequel"&&x.qid&&current.qid) add(current.qid,x.qid);
  }
  const reach=start=>{ const seen=new Set(),q=[...(edges.get(start)||[])];
    while(q.length){ const id=q.shift(); if(seen.has(id))continue; seen.add(id);
      for(const n of edges.get(id)||[]) q.push(n); } return seen; };
  const afterCurrent=current.qid?reach(current.qid):new Set();
  for(const x of list){
    if(x.current||!x.qid) continue;
    if(reach(x.qid).has(current.qid)) x.storyRelation="prequel";
    else if(afterCurrent.has(x.qid)) x.storyRelation="sequel";
    delete x.storyPrev; delete x.storyNext;
  }
  return list;
}
export function buildRelatedScopes({wiki,tmdb,ani,currentTitle}={}){
  let semanticUncertain=false;
  const aniAll=ani?.franchise||[];
  const aniSeries=aniAll.filter(x=>!["side","spinoff","parent"].includes(x.relation));
  const aniRelated=aniAll.filter(x=>["side","spinoff","parent"].includes(x.relation));
  const wikiAll=wiki?.items||[];
  const wikiRelated=wikiAll.filter(x=>x.scopeHint==="relatedWorks"||["original","remake"].includes(x.relation));
  let wikiMain=wikiAll.filter(x=>!wikiRelated.includes(x));
  const wikiScope=classifyRelatedScope(wiki?.franchiseName,wiki?.seriesType,wikiMain,currentTitle);
  if(wikiScope==="catalog"&&wikiMain.some(x=>!x.current)){
    semanticUncertain=true; wikiMain=wikiMain.filter(x=>x.current);
  }
  const tmdbItems=tmdb?.items||[];
  const hasTmdb=tmdbItems.some(x=>!x.current);
  const keyOf=x=>x.imdbId?"imdb:"+x.imdbId:x.anilistId?"anilist:"+x.anilistId:x.tmdbId?"tmdb:"+x.tmdbId:normU(x.title)+"|"+(x.year||"");
  let series=[],universe=[],relatedWorks=[...wikiRelated,...aniRelated];
  let universeName=null,universeSource=null,universeConfidence=null;
  if(hasTmdb){
    series=mergeFranchiseItems(tmdbItems,aniSeries);
    const seriesKeys=new Set(series.map(keyOf));
    const extras=wikiMain.filter(x=>!x.current&&!seriesKeys.has(keyOf(x))
      &&!series.some(y=>normU(y.title)===normU(x.title)&&Math.abs((y.year||0)-(x.year||0))<=1));
    if(extras.length){
      const stem=_scopeStem(tmdb.franchiseName||currentTitle);
      const stemExtras=extras.filter(x=>stem&&normU(x.title).includes(stem.split(" ")[0]));
      const otherExtras=extras.filter(x=>!stemExtras.includes(x));
      if(wikiScope==="series"&&stemExtras.length) series=mergeFranchiseItems(series,stemExtras);
      const universeExtras=wikiScope==="universe"?extras:otherExtras;
      if(universeExtras.length>=2||wikiScope==="universe"){
        const cur=series.find(x=>x.current)||wikiMain.find(x=>x.current);
        universe=mergeFranchiseItems(cur?[cur]:[],universeExtras);
        universeName=wikiScope==="universe"?wiki.franchiseName:null;
        universeSource=wikiScope==="universe"?"wikidata":"wikidata-extras";
        universeConfidence=wikiScope==="universe"?"high":"medium";
        if(wikiScope!=="universe") semanticUncertain=true;
      }else if(universeExtras.length===1) relatedWorks.push(universeExtras[0]);
    }
  }else if(wikiScope==="universe"&&wikiMain.some(x=>!x.current)){
    universe=wikiMain; universeName=wiki.franchiseName; universeSource="wikidata"; universeConfidence="high";
    series=aniSeries;
  }else{
    series=mergeFranchiseItems(wikiMain,aniSeries);
  }
  const finish=(items,scope)=>{
    let out=mergeFranchiseItems([],items||[]);
    const wikiCurrent=wikiAll.find(x=>x.current);
    const curItem=out.find(x=>x.current);
    if(curItem&&!curItem.qid&&wikiCurrent?.qid) curItem.qid=wikiCurrent.qid;
    out=annotateStoryRelations(out);
    out=normalizeScopeRelations(out,scope);
    if(!out.some(x=>!x.current)) return [];
    return out.map(slimRelatedItem).filter(Boolean);
  };
  series=finish(series,"series");
  universe=finish(universe,"universe");
  relatedWorks=finish(relatedWorks.filter(x=>!x.current),"relatedWorks");
  const group=(kind,name,items,source,confidence)=>({kind,name:name||null,total:items.length,
    truncated:false,complete:!semanticUncertain,source:source||null,confidence:confidence||"high",items});
  return {semanticUncertain,
    series:group("series",hasTmdb?tmdb.franchiseName:(wikiScope==="series"?wiki?.franchiseName:null),series,hasTmdb?"tmdb-collection":aniSeries.length?"anilist":"wikidata"),
    universe:group("universe",universeName,universe,universeSource,universeConfidence),
    relatedWorks:group("relatedWorks",null,relatedWorks,"wikidata/anilist","high")};
}
async function resolveWikidataImdbId(title,alt,year){
  for(const name of [...new Set([title,alt].filter(Boolean))].slice(0,2)){
    const lang=/[\u0600-\u06FF]/.test(name)?"ar":"en";
    const search=await wdApi({action:"wbsearchentities",search:name,language:lang,type:"item",limit:"10"}).catch(()=>null);
    const ids=(search?.search||[]).map(x=>x.id).filter(Boolean);
    if(!ids.length) continue;
    const j=await wdApi({action:"wbgetentities",ids:ids.join("|"),props:"claims|labels|aliases",languages:"en|ar|mul"}).catch(()=>null);
    const hits=[];
    for(const id of ids){
      const ent=j?.entities?.[id]; if(!ent) continue;
      const labels=[ent.labels?.en?.value,ent.labels?.ar?.value,ent.labels?.mul?.value,
        ...(ent.aliases?.en||[]).map(a=>a.value),...(ent.aliases?.ar||[]).map(a=>a.value)].filter(Boolean);
      if(!labels.some(l=>normU(l)===normU(name))) continue;
      const parsed=parseWikidataEntity(id,ent);
      if(parsed.imdbId&&(!year||!parsed.year||Math.abs(parsed.year-year)<=1)) hits.push(parsed.imdbId);
    }
    if(hits.length===1) return hits[0];
    if(hits.length>1) return null;
  }
  return null;
}
export async function relatedLookup(title,year,type,id,alt,env,anilistId){
  let tt=/^tt\d+$/.test(String(id||""))?id:null;
  if(!tt&&title) tt=await resolveTitleId(title,year,type,alt).catch(()=>null);
  if(!tt&&title) tt=await resolveWikidataImdbId(title,alt,year).catch(()=>null);
  const failedSources=[];
  const [wiki,ani,tmdbCol,more]=await Promise.all([
    tt?wikidataRelated(title,year,tt).then(w=>{ if(w.failed) failedSources.push("wikidata"); return w; })
      :Promise.resolve({franchiseName:null,items:[]}),
    (type==="anime"||anilistId)&&title?anilistRelated(title,year,alt,anilistId)
      .then(a=>{ if(a.failed) failedSources.push("anilist"); return a; })
      .catch(()=>{failedSources.push("anilist");return{franchise:[],similar:[],failed:true};})
      :Promise.resolve({franchise:[],similar:[],failed:false}),
    tt?tmdbCollection(tt,env).catch(()=>{failedSources.push("tmdb-collection");return{franchiseName:null,items:[]};})
      :Promise.resolve({franchiseName:null,items:[]}),
    tt?graphql(`query($id:ID!){title(id:$id){${REL_FIELDS} principalCredits{category{text} credits{name{id nameText{text}} category{text}}} moreLikeThisTitles(first:60){edges{node{${REL_FIELDS} principalCredits{category{text} credits{name{id nameText{text}} category{text}}}}}}}}`,{id:tt},"US",12000).catch(()=>{failedSources.push("imdb-morelike");return null;}):Promise.resolve(null),
  ]);
  if(!tt) failedSources.push("imdb-id");
  const ids=[...new Set([...wiki.items,...tmdbCol.items].map(x=>x.imdbId).filter(Boolean))].slice(0,60);
  const enriched=new Map();
  if(ids.length){
    const data=await graphql(`query($ids:[ID!]!){titles(ids:$ids){${REL_FIELDS}}}`,{ids},"US",10000).catch(()=>{failedSources.push("imdb-enrichment");return null;});
    for(const t of data?.titles||[]){ const x=mapReleaseTitle(t); if(x) enriched.set(x.imdbId,x); }
  }
  const enrichItem=x=>{
    const e=x.imdbId?enriched.get(x.imdbId):null;
    if(e&&!/^(movie|series)$/.test(e.type)) return null;
    if(!e&&!x.imdbId&&!x.current&&!x.anilistId) return null;
    return {...(e||{title:x.title,year:x.year,type:type==="anime"?"anime":"movie",releaseDate:x.releaseDate,poster:null,genres:[],imdbRating:null}),
      ...x,poster:x.poster||e?.poster||null,genres:x.genres?.length?x.genres:e?.genres||[],
      imdbRating:e?.imdbRating??x.imdbRating??null,votes:e?.votes??x.votes??null,
      releaseDate:x.releaseDate||e?.releaseDate||null,year:x.year??e?.year??null,
      imdbId:x.imdbId||e?.imdbId||null};
  };
  const wikiEnriched={...wiki,items:wiki.items.map(enrichItem).filter(Boolean)};
  const tmdbEnriched={...tmdbCol,items:tmdbCol.items.map(enrichItem).filter(Boolean)};
  const scopes=buildRelatedScopes({wiki:wikiEnriched,tmdb:tmdbEnriched,ani,currentTitle:title});
  if(scopes.semanticUncertain&&!failedSources.includes("semantic-scope")) failedSources.push("semantic-scope");
  const franchise=scopes.series.items;
  const recordItems=[...scopes.series.items,...scopes.universe.items,...scopes.relatedWorks.items];
  const recordIds=new Set(recordItems.map(x=>x.imdbId).filter(Boolean));
  const recordAniIds=new Set(recordItems.map(x=>x.anilistId).filter(Boolean));
  const recordKeys=new Set(recordItems.map(x=>normU(x.title)+"|"+(x.year||"")));
  const isRecord=x=>recordIds.has(x.imdbId)||recordAniIds.has(x.anilistId)
    ||recordKeys.has(normU(x.title)+"|"+(x.year||""))
    ||recordItems.some(y=>normU(y.title)===normU(x.title)&&Math.abs((y.year||0)-(x.year||0))<=1);
  const anchorRaw=more?.title||null;
  const anchorMapped=anchorRaw?mapReleaseTitle(anchorRaw):null;
  const anchor=anchorMapped?{...anchorMapped,
    type:type==="anime"?"anime":anchorMapped.type,
    people:peopleOfTitle(anchorRaw)}:null;
  let candidates=(anchorRaw?.moreLikeThisTitles?.edges||[])
    .map((e,i)=>{ const x=mapReleaseTitle(e?.node);
      return x?{...x,relation:"similar",closeness:100-i*2,
        people:peopleOfTitle(e?.node)}:null; })
    .filter(x=>x&&x.imdbId!==tt&&!isRecord(x));
  if((type==="anime"||anilistId)&&ani.similar.length){
    const aniCands=ani.similar.filter(x=>!isRecord(x))
      .map((x,i)=>({...x,relation:"similar",anilist:true,
        closeness:Math.min(60,x.closeness||60-i*2)}));
    const aniKeys=new Set(aniCands.map(x=>normU(x.title)+"|"+(x.year||"")));
    candidates=[...aniCands,
      ...candidates.filter(x=>!aniKeys.has(normU(x.title)+"|"+(x.year||"")))];
  }
  let similar=anchor?rankSimilarCandidates(anchor,candidates)
    :candidates.map(({people,closeness,anilist,...x})=>x);
  if(anchor&&similar.length<18&&recordItems.length<12){
    const exclude=new Set([tt,...recordIds,
      ...candidates.map(x=>x.imdbId).filter(Boolean)]);
    const extra=await filmographyCandidates(anchor,exclude)
      .catch(()=>{failedSources.push("imdb-filmography");return[];});
    const extraFiltered=extra.filter(x=>!isRecord(x));
    if(extraFiltered.length)
      similar=rankSimilarCandidates(anchor,[...candidates,...extraFiltered]);
  }
  const similarLight=similar.slice(0,48).map(slimRelatedItem).filter(Boolean);
  return {ok:true,source:"wikidata+imdb-morelike"+(type==="anime"||anilistId?"+anilist":""),
    imdbId:tt,franchiseName:scopes.series.name,franchise,
    series:scopes.series,universe:scopes.universe,relatedWorks:scopes.relatedWorks,
    semanticUncertain:scopes.semanticUncertain,
    similar:similarLight,similarTotal:similar.length,
    similarReturned:similarLight.length,similarTruncated:similar.length>48,
    ...completeness(failedSources,recordItems.length+similarLight.length>0)};
}

/* 2026-12-29 (Ahmad, All of a Sudden): writers Maho Isono / Lea Le
   Dimna / Makiko Miyano showed the clapper placeholder because IMDb
   has no primaryImage for them, and no fill covered writers at all
   (the AniList fill was anime-only and cast+directors only). Root
   fix generally: TMDB credits for the SAME work (found by IMDb id)
   fill missing cast/director/writer photos by exact unique name;
   ambiguous same-name people fill nothing, failure stays honest. */
export function tmdbCreditPhotos(credits){
  const rows=[];
  for(const p of [...(credits?.cast||[]),...(credits?.crew||[])])
    if(p?.id&&p?.name&&p?.profile_path)
      rows.push({id:"tmdb:"+p.id,name:p.name,
        photo:"https://image.tmdb.org/t/p/w500"+p.profile_path});
  return rows;
}
async function fillTmdbPersonPhotos(tt,people,env){
  if(!env?.TMDB_API_KEY||!people.some(p=>!p.photo)) return;
  const found=await tmdbJson(`/find/${tt}?external_source=imdb_id`,env).catch(()=>null);
  const movie=found?.movie_results?.[0], tv=found?.tv_results?.[0];
  const hit=movie?["movie",movie.id]:tv?["tv",tv.id]:null;
  if(!hit) return;
  const credits=await tmdbJson(`/${hit[0]}/${hit[1]}/${hit[0]==="tv"?"aggregate_credits":"credits"}`,env).catch(()=>null);
  if(!credits) return;
  const counts=new Map();
  for(const p of people) counts.set(normU(p.name),(counts.get(normU(p.name))||0)+1);
  const byName=uniquePersonPhotoMap(tmdbCreditPhotos(credits));
  for(const p of people){
    if(p.photo||counts.get(normU(p.name))>1) continue;
    const photo=byName.get(normU(p.name))?.photo;
    if(photo) p.photo=photo;
  }
}
async function titleInfoLookup(title,year,type,id,alt,env){
  let tt=/^tt\d+$/.test(String(id||""))?id:null;
  if(!tt&&title) tt=await resolveTitleId(title,year,type,alt);
  let ani=null;
  if(!tt&&title){ ani=await anilistTitleInfo(title,year)||(alt?await anilistTitleInfo(alt,year):null);
    if(ani?.english&&normU(ani.english)!==normU(title)) tt=await resolveTitleId(ani.english,year,type,title); }
  if(!tt){
    if(ani&&(ani.cast.length||ani.directors.length||ani.plot)) return {ok:true,source:"anilist-title-info",found:true,type:"anime",titleType:null,
      imdbRating:null,votes:null,anilistScore:ani.anilistScore??null,anilistPopularity:ani.anilistPopularity??null,
      castTotal:ani.cast.length,castReturned:ani.cast.length,castTruncated:false,
      complete:false,partial:true,failedSources:["imdb"],
      title:ani.english||title,originalTitle:ani.romaji&&ani.romaji!==(ani.english||title)?ani.romaji:null,englishTitle:ani.english||null,akaTitles:ani.romaji&&ani.romaji!==(ani.english||title)?[ani.romaji]:[],year:ani.year||null,releaseDate:null,stage:null,certificate:ani.isAdult?"18+":null,certificateRaw:ani.isAdult?"18+":null,certificateCountry:null,certificateCountryName:null,certificateSystem:ani.isAdult?"AniList":null,certificateFallback:false,certificateReason:null,parentsGuide:[],directors:ani.directors,writers:[],cast:ani.cast,castCharactersChecked:true,genres:ani.genres||[],countries:ani.countries||[],countryNames:[],languages:ani.languages||[],languageNames:[],plot:ani.plot||null,runtimeSec:ani.duration?ani.duration*60:null};
    return {ok:true,source:"imdb-title-info",found:false,complete:false,partial:true,failedSources:["imdb-title-info"],certificate:null,certificateRaw:null,certificateCountry:null,certificateCountryName:null,certificateSystem:null,certificateFallback:false,certificateReason:null,parentsGuide:[],directors:[],cast:[],castCharactersChecked:true};
  }
  const data=await graphql(`query($id:ID!){title(id:$id){id titleText{text} originalTitleText{text} akas(first:30){edges{node{text country{id} language{id}}}} releaseYear{year} titleType{id}
    titleGenres{genres{genre{text}}} releaseDate{day month year}
    productionStatus{currentProductionStage{text}}
    certificate{rating ratingReason country{id text}} certificates(first:100){edges{node{rating ratingReason country{id text} attributes{text}}}} countriesOfOrigin{countries{id text}} spokenLanguages{spokenLanguages{id text}} runtime{seconds} ratingsSummary{aggregateRating voteCount} plot{plotText{plainText}}
    productionBudget{budget{amount currency}}
    rankedLifetimeGrosses(first:5){edges{node{boxOfficeAreaType{code text} rank total{amount currency}}}}
    principalCredits{category{text} credits{name{${PERSON_FIELDS}} category{text} ... on Cast{characters{name}}}}
    credits(first:250){edges{node{name{${PERSON_FIELDS}} category{text} ... on Cast{characters{name}}}}}
    parentsGuide{categories{category{text} severity{text}}}
  }}`,{id:tt},"US");
  const t=data?.title; if(!t||t.id!==tt) return {ok:true,source:"imdb-title-info",found:false,complete:false,partial:true,failedSources:["imdb-title-info"],certificate:null,certificateRaw:null,certificateCountry:null,certificateCountryName:null,certificateSystem:null,certificateFallback:false,certificateReason:null,parentsGuide:[],directors:[],cast:[],castCharactersChecked:true};
  const principals=t.principalCredits||[];
  const pick=label=>(principals.find(g=>new RegExp(label,"i").test(g.category?.text||""))?.credits||[]);
  /* 2026-12-25 (Ahmad, Harry Potter): principalCredits listed only
     Stars and credits(first:24) was all cast, so director Mark Mylod
     and writer Francesca Gardiner (later in the full credits) never
     showed. Root fix generally: read credits(first:100) and take
     Director/Creator/Writer from principal AND full credits, deduped,
     creator and director both kept with their own role labels. */
  const creditEdges=(t.credits?.edges||[]).map(e=>e?.node).filter(Boolean);
  const byCategory=(re,role)=>{ const seen=new Set(),out=[];
    for(const c of [...pick("^"+re),...creditEdges.filter(c=>new RegExp("^"+re,"i").test(c.category?.text||""))]){
      const person=mapPerson(c.name,{role}); if(!person||seen.has(person.id)) continue;
      seen.add(person.id); out.push(person); }
    return out; };
  /* exact categories only: Casting/ADR/Dubbing/Sound Director
     are different jobs, never the film director (Look Back:
     Patrick Seitz = English ADR director only) */
  let directors=[...byCategory("creators?$","creator"),...byCategory("directors?$","director")];
  { const byId=new Map();
    for(const p of directors){ const prev=byId.get(p.id);
      if(!prev) byId.set(p.id,{...p,roles:[p.role]});
      else if(!prev.roles.includes(p.role)) prev.roles.push(p.role); }
    directors=[...byId.values()]; }
  const writers=byCategory("writers?$","writer");
  const castAll=mergeCastCredits(pick("stars"),creditEdges,10000);
  const cast=castAll.slice(0,18);
  /* v125: anime often has no IMDb director (AoT/Death Note) —
     AniList staff Director + voice actors fill only the gaps.
     v165: IMDb also has no primaryImage for many Japanese voice
     actors (Gen Satō / Konomi Tamura = 🎭 mask) while the cast list
     itself was non-empty, so the old empty-only fallback never ran.
     AniList photos now fill missing photos by exact person name
     (never by character — JP/EN actors of one character differ). */
  const kind=typeOf(t);
  const missingPhoto=[...cast,...directors].some(p=>!p.photo);
  const missingCharacter=cast.some(p=>!p.character);
  if((type==="anime"||kind==="anime")&&(!directors.length||!cast.length||missingPhoto||missingCharacter)){
    ani=ani||await anilistTitleInfo(title,year)||await anilistTitleInfo(t.titleText?.text,year)
      ||(t.originalTitleText?.text?await anilistTitleInfo(t.originalTitleText.text,year):null);
    if(ani){ if(!directors.length) directors=ani.directors; if(!cast.length) cast.push(...ani.cast);
      const nameCounts=new Map();
      for(const p of [...cast,...directors]) nameCounts.set(normU(p.name),(nameCounts.get(normU(p.name))||0)+1);
      const byName=uniquePersonPhotoMap(ani.photos);
      for(const p of [...cast,...directors]){
        if(nameCounts.get(normU(p.name))>1) continue;
        const hit=byName.get(normU(p.name));
        if(!p.photo&&hit?.photo) p.photo=hit.photo; }
      const charByName=uniquePersonCharacterMap(ani.characters);
      for(const p of cast){
        if(nameCounts.get(normU(p.name))>1) continue;
        const hit=charByName.get(normU(p.name));
        if(!p.character&&hit?.character?.length) p.character=hit.character.join(" / "); } }
  }
  if(kind!=="anime"&&cast.some(p=>!p.character)){
    const wikiChars=await Promise.race([
      wikiCastCharacters(t.titleText?.text||title,t.releaseYear?.year??t.releaseDate?.year??null,kind,cast).catch(()=>null),
      new Promise(res=>setTimeout(()=>res(null),4000))]);
    if(wikiChars){ const cc=new Map();
      for(const p of cast) cc.set(normU(p.name),(cc.get(normU(p.name))||0)+1);
      for(const p of cast) if(!p.character&&cc.get(normU(p.name))===1&&wikiChars.has(normU(p.name))) p.character=wikiChars.get(normU(p.name)); }
  }

  await Promise.race([fillTmdbPersonPhotos(tt,[...cast,...directors,...writers],env).catch(()=>null),
    new Promise(res=>setTimeout(res,5000))]);
  await fillMakerGenders([...directors,...writers]);
  return {ok:true,source:"imdb-title-info",found:true,imdbId:t.id,complete:true,partial:false,failedSources:[],
    castTotal:castAll.length,castReturned:cast.length,
    castTruncated:castAll.length>cast.length||creditEdges.length>=250,
    directorsReturned:directors.length,writersReturned:writers.length,
    ...(()=>{const ev=titleEvidenceOf(t);return {...ev,title:ev.title||title};})(),
    year:t.releaseYear?.year??t.releaseDate?.year??null,productionYear:t.releaseYear?.year??null,
    releaseYear:t.releaseDate?.year??t.releaseYear?.year??null,
    type:typeOf(t),titleType:t.titleType?.id||null,
    releaseDate:t.releaseDate?.year&&t.releaseDate?.month&&t.releaseDate?.day
      ?`${t.releaseDate.year}-${String(t.releaseDate.month).padStart(2,"0")}-${String(t.releaseDate.day).padStart(2,"0")}`:null,
    stage:stageOf(t),
    genres:(t.titleGenres?.genres||[]).map(g=>g?.genre?.text).filter(Boolean),
    ...pickCertificate(t), ...originOf(t),
    runtimeSec:t.runtime?.seconds??null,
    imdbRating:t.ratingsSummary?.aggregateRating??null,plot:t.plot?.plotText?.plainText||null,
    boxOffice:parseTitleBoxOffice(t),
    directors,writers,cast,castCharactersChecked:true,
    parentsGuide:(t.parentsGuide?.categories||[]).map(c=>({category:c.category?.text||"",severity:c.severity?.text||null})).filter(c=>c.category)};
}
async function anilistPersonLookup(sid){
  const data=await anilistGql(`query($id:Int){Staff(id:$id){id name{full} image{large} description(asHtml:false)
    dateOfBirth{year month day} homeTown primaryOccupations gender
    characters(sort:FAVOURITES_DESC,perPage:12){edges{node{name{full}} media{nodes{id title{english romaji} seasonYear format coverImage{large} averageScore popularity}}}}
    staffMedia(sort:POPULARITY_DESC,perPage:24){edges{staffRole node{id title{english romaji} seasonYear format coverImage{large} averageScore popularity}}}}}`,
    {id:Number(sid)});
  const s=data?.Staff; if(!s) throw Object.assign(new Error("لم يُعثر على هذا الشخص"),{status:404});
  const mapM=(m,extra={})=>m?.id?{imdbId:"anilist:"+m.id,anilistId:m.id,title:m.title?.english||m.title?.romaji||"",originalTitle:m.title?.romaji&&m.title.romaji!==m.title?.english?m.title.romaji:null,englishTitle:m.title?.english||null,akaTitles:m.title?.romaji&&m.title.romaji!==m.title?.english?[m.title.romaji]:[],
    year:m.seasonYear||null,type:"anime",poster:m.coverImage?.large||null,
    imdbRating:null,votes:null,anilistScore:m.averageScore??null,
    anilistPopularity:m.popularity??null,...extra}:null;
  const byId=new Map();
  for(const e of s.characters?.edges||[]) for(const m of e.media?.nodes||[]){
    const t=mapM(m,{role:"voice",character:e.node?.name?.full||null}); if(t&&!byId.has(t.imdbId)) byId.set(t.imdbId,t); }
  for(const e of s.staffMedia?.edges||[]){ const t=mapM(e.node,{role:/^director$/i.test((e.staffRole||"").trim())?"director":"cast"});
    if(t&&(!byId.has(t.imdbId)||t.role==="director")) byId.set(t.imdbId,t); }
  const filmographyAll=[...byId.values()].sort((a,b)=>(b.year||0)-(a.year||0));
  const filmography=filmographyAll.slice(0,60);
  const dob=s.dateOfBirth?.year?[s.dateOfBirth.year,s.dateOfBirth.month,s.dateOfBirth.day].filter(Boolean).join("-"):null;
  return {ok:true,source:"anilist-person",id:"anilist:"+s.id,name:s.name?.full||"",
    photo:s.image?.large&&!/\/default\.(?:jpg|png)/i.test(s.image.large)?s.image.large:null,
    bio:(s.description||"").replace(/<[^>]+>/g,"").replace(/~![\s\S]*?!~/g,"").replace(/__(.+?)__/g,"$1").replace(/\[(.+?)\]\([^)]*\)/g,"$1").trim()||null,birthDate:dob,deathDate:null,
    birthLocation:s.homeTown||null,deathLocation:null,professions:s.primaryOccupations||[],gender:/female/i.test(s.gender||"")?"female":/male/i.test(s.gender||"")?"male":null,
    knownFor:filmography.slice(0,12),filmography,
    filmographyTotal:filmographyAll.length,filmographyReturned:filmography.length,
    filmographyTruncated:filmographyAll.length>filmography.length,
    complete:false,partial:true,failedSources:[]};
}
async function personLookup(id,name){
  const aniId=String(id||"").match(/^anilist:(\d+)$/)?.[1];
  if(aniId) return anilistPersonLookup(aniId);
  const explicitNm=String(id||"").match(/^nm\d+$/)?.[0]||null;
  if(explicitNm){
    /* An explicit person ID is identity. Never substitute a
       same-name person or a Wikipedia namesake when IMDb fails:
       an honest error beats another person's photo/bio. */
    const person=await imdbPerson(explicitNm);
    if(person.id!==explicitNm)
      throw Object.assign(new Error("تعذّر التحقق من هوية هذا الشخص"),{status:502});
    return person;
  }
  const nm=name?await resolvePersonId(name):null;
  if(nm==="ambiguous")
    throw Object.assign(new Error("عدة أشخاص بهذا الاسم — تعذّر تحديد المقصود"),{status:409});
  if(nm) return imdbPerson(nm);
  /* Wikipedia only when IMDb has NO exact-name person at all;
     ambiguous namesakes never fill (identity rule) */
  const fb=await wikipediaPerson(name,null); if(fb) return fb;
  throw Object.assign(new Error("معرّف شخص غير صالح"),{status:400});
}

/* v127 (Ahmad): Yasujirō Ozu person page failed empty with loading+error
   together. Verified live: id nm0654868 and name search (with and
   without diacritic) are fine — the failure was transport: proxy 429
   (ratings/poster bursts) / heavy credits(first:250) vs 8s timeout,
   and the client appended the error under the loading line. Root fix:
   lighter query + longer timeout + one retry + name resolution
   (diacritic-insensitive) + Wikipedia fallback before any error. */
async function resolvePersonId(name){
  const clean=String(name||"").trim(); if(!clean) return null;
  const variants=[...new Set([clean,clean.normalize("NFKD").replace(/[\u0300-\u036f]/g,"")])];
  for(const v of variants){
    const data=await graphql(`query($s:String!){mainSearch(first:10,options:{searchTerm:$s,type:NAME}){edges{node{entity{... on Name{id nameText{text}}}}}}}`,{s:v},"US",10000).catch(()=>null);
    const hits=[...new Map((data?.mainSearch?.edges||[]).map(e=>e?.node?.entity).filter(Boolean)
      .filter(n=>n.id&&normU(n.nameText?.text)===normU(clean))
      .map(n=>[n.id,n])).values()];
    if(hits.length===1) return hits[0].id;
    if(hits.length>1) return "ambiguous"; /* same name, several people: no fill ever */
  }
  return null;
}
async function wikipediaPerson(name,id){
  const clean=String(name||"").trim(); if(!clean) return null;
  try{
    const sr=await fetchTimeout(`https://en.wikipedia.org/w/api.php?action=query&list=search&srsearch=${encodeURIComponent(clean)}&srlimit=5&format=json`,
      {headers:{"User-Agent":"MMZ/1.0 (movie app; person lookup)"}},6000);
    const sj=await sr.json().catch(()=>null);
    const pages=(sj?.query?.search||[]).filter(p=>normU(p.title)===normU(clean));
    if(pages.length!==1) return null; /* disambiguated namesakes are not identity */
    const page=pages[0];
    const res=await fetchTimeout(`https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(page.title.replace(/ /g,"_"))}`,
      {headers:{"User-Agent":"MMZ/1.0 (movie app; person lookup)"}},6000);
    if(!res.ok) return null;
    const j=await res.json();
    if(normU(j.title)!==normU(clean)) return null;
    return {ok:true,source:"wikipedia-person",id:id||null,name:j.title,photo:j.thumbnail?.source||j.originalimage?.source||null,
      bio:j.extract||null,birthDate:null,deathDate:null,birthLocation:null,deathLocation:null,
      professions:j.description?[j.description]:[],gender:null,knownFor:[],filmography:[]};
  }catch{ return null; }
}
async function imdbPerson(nm){
  const query=`query($id:ID!){name(id:$id){${PERSON_FIELDS}
    bio{text{plainText}} birthDate{date} deathDate{date} birthLocation{text} deathLocation{text}
    primaryProfessions{category{text}}
    knownFor(first:12){edges{node{title{id titleText{text} originalTitleText{text} akas(first:12){edges{node{text country{id} language{id}}}} spokenLanguages{spokenLanguages{id text}} countriesOfOrigin{countries{id text}} releaseYear{year} titleType{id} primaryImage{url} ratingsSummary{aggregateRating voteCount} releaseDate{day month year} productionStatus{currentProductionStage{text}} titleGenres{genres{genre{text}}}}}}}
    credits(first:250){edges{node{title{id titleText{text} originalTitleText{text} akas(first:12){edges{node{text country{id} language{id}}}} spokenLanguages{spokenLanguages{id text}} countriesOfOrigin{countries{id text}} releaseYear{year} titleType{id} primaryImage{url} ratingsSummary{aggregateRating voteCount} releaseDate{day month year} productionStatus{currentProductionStage{text}} titleGenres{genres{genre{text}}}} category{text} ... on Cast{characters{name}}}}}
  }}`;
  let data=null,lastErr=null;
  for(let i=0;i<2&&!data?.name;i++){ try{ data=await graphql(query,{id:nm},"US",15000); }catch(e){ lastErr=e; } }
  const n=data?.name; if(!n) throw lastErr||Object.assign(new Error("لم يُعثر على هذا الشخص"),{status:404});
  const mapT=(t,extra={})=>t?.id?{imdbId:t.id,...titleEvidenceOf(t),...originOf(t),
    year:t.releaseYear?.year??null,type:typeOf(t),titleType:t.titleType?.id||null,poster:t.primaryImage?.url||null,
    releaseDate:t.releaseDate?.year&&t.releaseDate?.month&&t.releaseDate?.day
      ?`${t.releaseDate.year}-${String(t.releaseDate.month).padStart(2,"0")}-${String(t.releaseDate.day).padStart(2,"0")}`:null,
    stage:stageOf(t),genres:(t.titleGenres?.genres||[]).map(g=>g?.genre?.text).filter(Boolean),
    imdbRating:t.ratingsSummary?.aggregateRating??null,votes:t.ratingsSummary?.voteCount??null,...extra}:null;
  /* 2026-12-24: knownFor was unfiltered (credits were type-filtered,
     knownFor was not) and tvSeries includes news/talk/channel/stage
     programmes. One real-work gate for both lists: allowed titleType
     + no News/Talk-Show/Reality-TV/Game-Show genre + no channel/
     news/stage-live title + no Self/Guest/Host series appearance. */
  const isRealWork=(t,character)=>{
    if(!t||!["movie","tvSeries","tvMiniSeries","tvMovie"].includes(String(t.titleType?.id||""))) return false;
    const genres=(t.titleGenres?.genres||[]).map(g=>String(g?.genre?.text||"").toLowerCase());
    if(genres.some(g=>["news","talk-show","reality-tv","game-show"].includes(g))) return false;
    const title=String(t.titleText?.text||"").trim();
    if(/\b(?:theatre|theater) live\b/i.test(title)) return false;
    if(t.titleType?.id!=="movie"&&/\b(?:channel|noticias|news|talk show)\b/i.test(title)) return false;
    if(/^tv/i.test(String(t.titleType?.id||""))&&/^(?:self|himself|herself|themselves|guest|host|presenter|interviewee)\b/i.test(String(character||"").trim())) return false;
    return true; };
  const knownFor=(n.knownFor?.edges||[]).filter(e=>isRealWork(e?.node?.title)).map(e=>mapT(e?.node?.title)).filter(Boolean);
  const byId=new Map();
  for(const e of n.credits?.edges||[]){ const c=e?.node; const cat=c?.category?.text||"";
    if(!/^(director|actor|actress|writer|creator|producer|composer)$/i.test(cat)) continue;
    const t=mapT(c.title,{role:/director/i.test(cat)?"director":/writer/i.test(cat)?"writer":/creator/i.test(cat)?"creator":"cast",
      character:(c.characters||[]).map(x=>x.name).filter(Boolean).join(" / ")||null});
    if(!t||!isRealWork(c.title,t.character)) continue;
    const prev=byId.get(t.imdbId);
    if(!prev||(t.role==="director"&&prev.role!=="director")) byId.set(t.imdbId,t);
    else if(t.character&&prev.character!==t.character){
      const known=new Set(String(prev.character||"").split(" / ").filter(Boolean));
      t.character.split(" / ").forEach(x=>known.add(x));
      prev.character=[...known].join(" / ")||null; }
  }
  const filmographyAll=[...byId.values()].sort((a,b)=>(b.year||0)-(a.year||0)||(b.imdbRating||0)-(a.imdbRating||0));
  const filmography=filmographyAll.slice(0,60);
  return {ok:true,source:"imdb-person",id:n.id,name:n.nameText?.text||"",photo:n.primaryImage?.url||null,
    bio:n.bio?.text?.plainText||null,birthDate:n.birthDate?.date||null,deathDate:n.deathDate?.date||null,
    birthLocation:n.birthLocation?.text||null,deathLocation:n.deathLocation?.text||null,
    professions:(n.primaryProfessions||[]).map(x=>x.category?.text).filter(Boolean),
    gender:(()=>{ const cats=[...(n.primaryProfessions||[]).map(x=>x.category?.text||""),
      ...(n.credits?.edges||[]).map(e=>e?.node?.category?.text||"")].join(" ");
      return /\bactress\b/i.test(cats)?"female":/\bactor\b/i.test(cats)?"male":null; })(),
    knownFor,filmography,filmographyTotal:filmographyAll.length,
    filmographyReturned:filmography.length,
    filmographyTruncated:filmographyAll.length>filmography.length||(n.credits?.edges||[]).length>=250,
    complete:(n.credits?.edges||[]).length<250,partial:(n.credits?.edges||[]).length>=250,failedSources:[]};
}

/* v127: seasons/episodes for series+anime. Verified live GraphQL:
   title{episodes{displayableSeasons episodes(filter includeSeasons)}}
   Breaking Bad 5 seasons/Pilot 9.1, Game of Thrones 8/Winter Is
   Coming 8.9, Attack on Titan 4+unknown/ep1 9.2. Episode 0 unaired
   pilots and "unknown" specials are excluded from the main list;
   missing rating/date/runtime stay null (honest «—»). */
async function episodesLookup(title,year,type,id,alt){
  let tt=/^tt\d+$/.test(String(id||""))?id:null;
  if(!tt&&title) tt=await resolveTitleId(title,year,type,alt);
  if(!tt&&type==="anime"&&title){ const ani=await anilistTitleInfo(title,year);
    if(ani?.english) tt=await resolveTitleId(ani.english,year,type,title); }
  if(!tt) return {ok:true,source:"imdb-episodes",found:false,seasons:[],complete:false,partial:true,failedSources:["imdb-id"]};
  const head=await graphql(`query($id:ID!){title(id:$id){id titleText{text} originalTitleText{text} akas(first:30){edges{node{text country{id} language{id}}}} spokenLanguages{spokenLanguages{id text}} countriesOfOrigin{countries{id text}} releaseYear{year} titleType{id}
    episodes{displayableSeasons(first:40){total edges{node{season text}}}}}}`,{id:tt},"US",12000);
  const t=head?.title; if(!t) return {ok:true,source:"imdb-episodes",found:false,seasons:[],complete:false,partial:true,failedSources:["imdb"]};
  const seasonNums=(t.episodes?.displayableSeasons?.edges||[]).map(e=>e?.node?.season)
    .filter(x=>/^\d+$/.test(String(x||""))&&Number(x)>=1);
  const failedSources=[];
  const seasonsTotal=head?.title?.episodes?.displayableSeasons?.total??seasonNums.length;
  const seasonRows=await mapLimit(seasonNums.slice(0,40),3,async sn=>{
    let edges=[],after=null,total=0,seasonHasNext=false;
    for(let page=0;page<6;page++){
      const data=await graphql(`query($id:ID!,$seasons:[String!]!,$after:ID){title(id:$id){episodes{episodes(first:100,after:$after,filter:{includeSeasons:$seasons}){total pageInfo{hasNextPage endCursor} edges{node{id titleText{text} releaseDate{day month year} runtime{seconds} ratingsSummary{aggregateRating voteCount} plot{plotText{plainText}} series{displayableEpisodeNumber{episodeNumber{episodeNumber text} displayableSeason{season text}}}}}}}}}`,
        {id:tt,seasons:[String(sn)],after},"US",15000);
      const conn=data?.title?.episodes?.episodes; if(!conn) break;
      total=conn.total||total; edges.push(...(conn.edges||[]));
      seasonHasNext=!!conn.pageInfo?.hasNextPage;
      if(!seasonHasNext) break; after=conn.pageInfo.endCursor;
    }
    const eps=edges.map(e=>e?.node).filter(Boolean).map(n=>{
      const den=n.series?.displayableEpisodeNumber;
      const epNum=Number(den?.episodeNumber?.episodeNumber);
      const rd=n.releaseDate;
      return {imdbId:n.id,season:Number(den?.displayableSeason?.season||sn),episode:epNum,
        title:n.titleText?.text||"",airDate:rd?.year&&rd?.month&&rd?.day?`${rd.year}-${String(rd.month).padStart(2,"0")}-${String(rd.day).padStart(2,"0")}`:null,
        runtimeMin:n.runtime?.seconds?Math.round(n.runtime.seconds/60):null,
        imdbRating:n.ratingsSummary?.aggregateRating??null,votes:n.ratingsSummary?.voteCount??null,
        synopsis:n.plot?.plotText?.plainText||null};
    }).filter(e=>e.episode>=1).sort((a,b)=>a.episode-b.episode);
    return eps.length?{season:Number(sn),episodes:eps,
      total:total||eps.length,returned:eps.length,
      truncated:seasonHasNext||(total>0&&eps.length<total)}:null;
  });
  const seasons=seasonRows.filter(Boolean);
  /* 2026-12-25 (Ahmad): episode synopses «not working in any series».
     Root: IMDb plot is null for many episodes (all of Harry Potter),
     and there was no second source. TVmaze (free, no key) fills ONLY
     missing name/synopsis/airdate/runtime by exact show name + year
     and season/episode number; IMDb rating/title stay primary. If
     IMDb has no seasons at all, TVmaze seasons stand alone. */
  try{
    const showName=t.titleText?.text||title, showYear=t.releaseYear?.year??null;
    const search=await fetchTimeout(`https://api.tvmaze.com/search/shows?q=${encodeURIComponent(showName)}`,
      {headers:{"User-Agent":"MMZ/1.0 (movie app; episodes)"}},8000).then(r=>r.ok?r.json():null).catch(()=>null);
    const mazeCands=(search||[]).map(x=>x.show).filter(sh=>sh&&normU(sh.name)===normU(showName)
      &&(!showYear||!sh.premiered||Math.abs(Number(String(sh.premiered).slice(0,4))-showYear)<=1));
    const hit=mazeCands.length===1?mazeCands[0]:null; /* yearless same-name shows never borrow episodes */
    if(hit?.id){
      const maze=await fetchTimeout(`https://api.tvmaze.com/shows/${hit.id}/episodes`,
        {headers:{"User-Agent":"MMZ/1.0 (movie app; episodes)"}},10000).then(r=>r.ok?r.json():null).catch(()=>null);
      const strip=h=>h?String(h).replace(/<[^>]+>/g," ").replace(/\s+/g," ").trim()||null:null;
      const byKey=new Map((maze||[]).filter(e=>e.season>=1&&e.number>=1)
        .map(e=>[e.season+"-"+e.number,e]));
      if(seasons.length){
        for(const sn of seasons) for(const e of sn.episodes){
          const mz=byKey.get(sn.season+"-"+e.episode); if(!mz) continue;
          if(!e.synopsis) e.synopsis=strip(mz.summary);
          if((!e.title||/^episode\s*#/i.test(e.title))&&mz.name&&!/^tba$/i.test(mz.name)) e.title=mz.name;
          if(!e.airDate&&mz.airdate) e.airDate=mz.airdate;
          if(!e.runtimeMin&&mz.runtime) e.runtimeMin=mz.runtime;
        }
      }else if(byKey.size){
        const grouped=new Map();
        for(const mz of byKey.values()){
          if(!grouped.has(mz.season)) grouped.set(mz.season,[]);
          grouped.get(mz.season).push({imdbId:null,season:mz.season,episode:mz.number,
            title:mz.name&&!/^tba$/i.test(mz.name)?mz.name:"",airDate:mz.airdate||null,
            runtimeMin:mz.runtime||null,imdbRating:null,votes:null,synopsis:strip(mz.summary)});
        }
        for(const [sn,eps] of [...grouped].sort((a,b)=>a[0]-b[0]))
          seasons.push({season:sn,episodes:eps.sort((a,b)=>a.episode-b.episode)});
      }
    }
  }catch{ failedSources.push("tvmaze"); }
  /* v358: an announced season whose only record is an undated
     generic placeholder (Harry Potter S2 = Episode #2.1, no date/
     runtime/rating/story) is NOT a released season and its record
     is not a known episode. Counts use known episodes/seasons;
     announced seasons stay listed, labelled by the client. */
  for(const sn of seasons){
    for(const e of sn.episodes)
      e.placeholder=/^episode\s*#/i.test(e.title||"")&&!e.airDate
        &&!e.runtimeMin&&e.imdbRating==null&&!e.synopsis;
    sn.knownEpisodes=sn.episodes.filter(e=>!e.placeholder).length;
    sn.announcedOnly=sn.knownEpisodes===0; }
  const knownSeasons=seasons.filter(x=>!x.announcedOnly).length;
  const announcedSeasons=seasons.length-knownSeasons;
  const truncated=seasons.some(x=>x.truncated)||seasonsTotal>seasonNums.length;
  return {ok:true,source:"imdb-episodes",found:seasons.length>0,imdbId:t.id,
    ...(()=>{const ev=titleEvidenceOf(t);return {...ev,title:ev.title||title};})(),year:t.releaseYear?.year??null,type:typeOf(t),titleType:t.titleType?.id||null,
    totalEpisodes:seasons.reduce((a,x)=>a+(x.knownEpisodes??x.episodes.length),0),
    seasonsTotal:knownSeasons,announcedSeasons,seasonsReturned:seasons.length,truncated,seasons,
    complete:seasons.length>0&&!truncated&&!failedSources.length,
    partial:!seasons.length||truncated||failedSources.length>0,failedSources};
}


/* ===== v164 /news: cinema news + trailers today, self-updating =====
   Verified = a named publisher's own RSS item with its publication
   date and original link, never a rumour/leak/theory/listicle.
   Categories are strict keyword evidence in the headline/summary:
   trailer/teaser, filming/production, post-production, or a hard
   industry event (casting, release date, renewal, sequel, premiere,
   festival, box office). IMDb production stages are merged
   client-side from /releases. 30-minute isolate cache; one failing
   feed never kills the others. */
const NEWS_FEEDS=[
  {source:"Collider",url:"https://collider.com/feed/category/movie-news/"},
  {source:"SlashFilm",url:"https://www.slashfilm.com/feed/"},
  {source:"Screen Rant",url:"https://screenrant.com/feed/"},
];
const NEWS_EXCLUDE=/\b(rumor|rumour|leak|leaked|reportedly|theory|theories|explained|ranked|ranking|best|worst|every|things you|did you know|quiz|review|recap|fan theory|might|could|may have)\b/i;
export function newsCategory(title,summary=""){
  /* v188 accuracy: category evidence must be in the HEADLINE —
     a summary mentioning a trailer/filming does not make the
     story a trailer/production story. */
  const t=String(title||"").toLowerCase();
  if(/\b(rumor|rumour|leak|leaked|reportedly)\b/.test(t)) return null;
  /* v169: an obituary is «حديث السينما» news, never awards news —
     even when the summary recites the person's Oscars. */
  if(/\b(dead at|dies at|died at|death of|obituary|passes away|passed away|in memoriam)\b/i.test(title)) return "news";
  if(NEWS_EXCLUDE.test(t)) return null;
  if(/\b(trailer|teaser)\b/.test(t)) return "trailer";
  if(/post[- ]production|picture lock|final cut|in the editing room|editing (?:has )?begun|vfx work/.test(t)) return "post";
  if(/begins filming|starts filming|filming begins|now filming|production begins|begun production|starts production|wraps filming|wrapped filming|wraps production|wrapped production|principal photography|on set|filming underway|production underway/.test(t)) return "filming";
  if(/\b(casting|cast as|joins the cast|release date|renewed|renewal|sequel|prequel|spin-?off|premiere|film festival|box office|greenlit|greenlight|officially announced|announces|confirmed|acquires|distribution rights|starts streaming|coming to theaters)\b/.test(t)) return "news";
  return null;
}
export function newsBodyComplete(blocks,body,desc=""){
  const plain=String(body||"").replace(/^##\s*/gm,"");
  return (blocks||[]).length>=3&&plain.length>=350
    &&!(desc&&plain.length<String(desc).length*1.8);
}
const httpsUrl=u=>String(u||"").replace(/^http:\/\//i,"https://");
const xmlText=(block,tag,keepTags=false)=>{
  const m=block.match(new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>`,"i"));
  if(!m) return "";
  return decodeEntities(m[1].replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g,"$1"),keepTags);
};
export function parseNewsFeed(xml,source,now=Date.now()){
  const out=[];
  for(const m of String(xml||"").matchAll(/<item(?:\s[^>]*)?>([\s\S]*?)<\/item>/gi)){
    const b=m[1];
    const title=xmlText(b,"title");
    const link=xmlText(b,"link");
    const publishedAt=xmlText(b,"pubDate")||xmlText(b,"dc:date");
    const ts=Date.parse(publishedAt);
    if(!title||!/^https?:\/\//.test(link)||!Number.isFinite(ts)) continue;
    if(ts<now-72*3600*1000||ts>now+2*3600*1000) continue;
    const rawSummary=xmlText(b,"description");
    const category=newsCategory(title,rawSummary);
    if(!category) continue;
    const img=(b.match(/<media:(?:content|thumbnail)[^>]+url=["']([^"']+)["']/i)
      ||b.match(/<enclosure[^>]+url=["']([^"']+)["'][^>]*type=["']image/i)
      ||b.match(/<img[^>]+src=["']([^"']+)["']/i))?.[1]||null;
    /* 2026-12-24 (Ahmad: «الخبر من جواه فاضي»): the detail page had
       only a 240-char stub. Carry the publisher's full feed body
       (content:encoded when present) so MMZ can show the whole
       translated article; summary stays the short card line. */
    const encoded=xmlText(b,"content:encoded",true);
    const feedBlocks=encoded?extractNewsBlocks(encoded):[];
    const feedBody=feedBlocks.join("\n\n").trim();
    const summaryFull=decodeEntities(rawSummary)||feedBody;
    out.push({title,link:httpsUrl(link),source,category,publishedAt:new Date(ts).toISOString(),
      summary:summaryFull.slice(0,600)||null,summaryTruncated:summaryFull.length>600,
      body:feedBody||null,bodyComplete:newsBodyComplete(feedBlocks,feedBody,summaryFull),
      image:img&&/^https?:\/\//.test(img)?httpsUrl(decodeEntities(img)):null});
  }
  return out;
}
/* ===== 2026-12-27 full news article (Ahmad screenshot: «هو ده
   اجمالي الخبر» — Quirrell showed ONE 146-char RSS description
   sentence, then «قصة العمل», so the summary read as the whole
   story). Verified live: /news returned body:null for both Harry
   Potter items because these publishers' RSS carries description
   only, no content:encoded; the SlashFilm article itself is many
   paragraphs with headings and a quote. Root fix generally for
   every publisher/category (نبض الشاشة + حديث الجوائز): on open,
   fetch the article from its own allowlisted publisher page and
   extract the complete body in order; RSS summary is only a
   labelled fallback, never dressed as the full خبر. No arbitrary
   URL fetching: https + the three news publishers only, final
   redirect host re-checked. */
const NEWS_ARTICLE_HOSTS=new Map([
  ["collider.com","Collider"],["www.collider.com","Collider"],
  ["slashfilm.com","SlashFilm"],["www.slashfilm.com","SlashFilm"],
  ["screenrant.com","Screen Rant"],["www.screenrant.com","Screen Rant"],
]);
const NEWS_BOILERPLATE=/^(advertisement|continue reading|read more|related|related articles?|recommended|trending now|sign up|subscribe|newsletter|follow us|share|comments?|leave a comment|image credit|photo credit|source:|via:|tags?:|about the author|more from|you may also like|up next|watch|listen)\b/i;
function newsBlockText(html){
  return decodeEntities(String(html||"")
    .replace(/<br\s*\/?>/gi," ")
    .replace(/<img\b[^>]*>/gi," ")
    .replace(/<[^>]+>/g," "));
}
function stripNewsChrome(html){
  let h=String(html||"");
  h=h.replace(/<!--[\s\S]*?-->/g," ");
  h=h.replace(/<(script|style|noscript|svg|iframe|form|nav|aside|footer|header|button|select|textarea|figure|picture|video|audio)\b[^>]*>[\s\S]*?<\/\1>/gi," ");
  h=h.replace(/<(input|img|source|track)\b[^>]*\/?>/gi," ");
  /* publisher chrome by class/id — never the article body itself */
  h=h.replace(/<(div|section|ul|ol)\b[^>]*(?:class|id)=["'][^"']*(?:advert|ad-slot|ad-container|newsletter|related|recommend|social|share-buttons|comment|promo|sidebar|trending|read-more|author-bio|breadcrumb|paywall|subscribe|signup|sign-up|tag-list|topic-list)[^"']*["'][^>]*>[\s\S]*?<\/\1>/gi," ");
  return h;
}
export function extractNewsBlocks(html){
  const h=stripNewsChrome(html);
  const blocks=[],seen=new Set();
  const re=/<(h2|h3|h4|p|li|blockquote)\b[^>]*>([\s\S]*?)<\/\1>/gi;
  let m;
  while((m=re.exec(h))){
    const tag=m[1].toLowerCase();
    /* a blockquote wrapping <p> is captured once as the quote;
       skip the inner paragraph when the scan reaches it */
    let text=newsBlockText(m[2]);
    if(!text) continue;
    if(tag==="li") text="• "+text.replace(/^•\s*/,"");
    if(/^h[234]$/.test(tag)) text="## "+text;
    const key=text.replace(/^##\s*/,"").toLowerCase();
    if(seen.has(key)) continue;
    const plain=text.replace(/^(?:##|•)\s*/,"");
    if(NEWS_BOILERPLATE.test(plain)) continue;
    if(plain.length<18&&!/^##/.test(text)) continue;
    if(/^(?:[A-Z][\w.'-]+(?:\s+[A-Z][\w.'-]+){0,3}\/(?:HBO|Warner Bros\.?|Netflix|Disney|Universal|Paramount|Sony|Amazon|Apple TV\+?|Collider|SlashFilm|Screen Rant))$/.test(plain)) continue;
    seen.add(key); blocks.push(text);
  }
  return blocks;
}
function newsJsonLdArticle(html){
  let best=null;
  for(const m of String(html||"").matchAll(/<script\b[^>]*type=["']application\/ld\+json["'][^>]*>([\s\S]*?)<\/script>/gi)){
    let data; try{ data=JSON.parse(m[1].trim()); }catch{ continue; }
    const walk=v=>{
      if(!v||typeof v!=="object") return;
      if(Array.isArray(v)){ v.forEach(walk); return; }
      const types=[].concat(v["@type"]||[]).join(" ");
      if(/NewsArticle|Article|BlogPosting/i.test(types)&&typeof v.articleBody==="string"){
        const body=decodeEntities(v.articleBody);
        if(body&&(!best||body.length>best.body.length))
          best={body,headline:decodeEntities(v.headline||"")||null,
            author:decodeEntities([].concat(v.author||[]).map(a=>a?.name||a).filter(Boolean).join(", "))||null,
            publishedAt:v.datePublished||null};
      }
      Object.values(v).forEach(walk);
    };
    walk(data);
  }
  return best;
}
export function parseNewsArticleHtml(html,url=""){
  const raw=String(html||"");
  const ld=newsJsonLdArticle(raw);
  const regions=[];
  for(const m of raw.matchAll(/<article\b[^>]*>([\s\S]*?)<\/article>/gi)) regions.push(m[1]);
  for(const m of raw.matchAll(/<main\b[^>]*>([\s\S]*?)<\/main>/gi)) regions.push(m[1]);
  if(!regions.length) regions.push(raw);
  let blocks=[];
  for(const region of regions){
    const got=extractNewsBlocks(region);
    if(got.join("\n\n").length>blocks.join("\n\n").length) blocks=got;
  }
  let body=blocks.join("\n\n").trim();
  let method="article-html";
  /* JSON-LD articleBody wins only when clearly more complete
     than the extracted blocks (some templates hide paragraphs) */
  if(ld?.body&&ld.body.length>body.length*1.25){
    body=ld.body; blocks=body.split(/\n{2,}/).map(x=>x.trim()).filter(Boolean);
    method="json-ld";
  }
  const desc=decodeEntities(raw.match(/<meta\b[^>]*(?:name|property)=["'](?:description|og:description)["'][^>]*content=["']([^"']*)["']/i)?.[1]
    ||raw.match(/<meta\b[^>]*content=["']([^"']*)["'][^>]*(?:name|property)=["'](?:description|og:description)["']/i)?.[1]||"");
  const title=ld?.headline
    ||decodeEntities(raw.match(/<meta\b[^>]*property=["']og:title["'][^>]*content=["']([^"']*)["']/i)?.[1]||"")
    ||decodeEntities(raw.match(/<title[^>]*>([\s\S]*?)<\/title>/i)?.[1]||"")||null;
  const plain=body.replace(/^##\s*/gm,"");
  const complete=newsBodyComplete(blocks,body,desc);
  return {title,body:body||null,blocks:blocks.length,chars:plain.length,
    complete,method,author:ld?.author||null,publishedAt:ld?.publishedAt||null,url};
}
/* Redirects are followed manually: every hop's host/protocol/port
   is validated BEFORE the request is made, never after. */
async function fetchValidated(rawUrl,headers,hostOk,ms=12000){
  let current=String(rawUrl);
  for(let hop=0;hop<=3;hop++){
    const u=new URL(current);
    if(u.protocol!=="https:"||u.username||u.password||(u.port&&u.port!=="443")||!hostOk(u.hostname.toLowerCase(),u))
      throw new Error("حوّل المصدر الطلب إلى موقع غير معروف");
    const res=await fetchTimeout(current,{headers,redirect:"manual"},ms);
    if(![301,302,303,307,308].includes(res.status)) return res;
    const loc=res.headers.get("location"); if(!loc) return res;
    current=new URL(loc,current).toString();
  }
  throw new Error("تحويلات كثيرة من المصدر");
}
const newsArticleCache=new Map();
async function newsArticleLookup(rawUrl){
  let u; try{ u=new URL(String(rawUrl||"")); }catch{
    throw Object.assign(new Error("أرسل رابط الخبر الأصلي"),{status:400}); }
  const source=NEWS_ARTICLE_HOSTS.get(u.hostname.toLowerCase());
  if(u.protocol!=="https:"||!source||u.username||u.password||(u.port&&u.port!=="443"))
    throw Object.assign(new Error("رابط الخبر يجب أن يكون من ناشري أخبار MMZ"),{status:400});
  u.hash="";
  const key=u.toString();
  const hit=newsArticleCache.get(key);
  if(hit&&Date.now()-hit.at<24*3600*1000) return hit.body;
  const res=await fetchValidated(key,{
    "User-Agent":"Mozilla/5.0 (Linux; Android 14; Redmi Note 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
    Accept:"text/html,application/xhtml+xml"},h=>NEWS_ARTICLE_HOSTS.has(h),12000);
  if(!res.ok) throw new Error(`${source} HTTP ${res.status}`);
  let finalUrl=key; try{ finalUrl=res.url||key; }catch{}
  let fu; try{ fu=new URL(finalUrl); }catch{ fu=u; }
  if(fu.protocol!=="https:"||!NEWS_ARTICLE_HOSTS.has(fu.hostname.toLowerCase()))
    throw new Error("حوّل الناشر الخبر إلى موقع غير معروف");
  const html=await res.text();
  if(/just a moment|attention required|captcha|are you a robot/i.test(html.slice(0,4000)))
    throw new Error("حظر الناشر جلب الخبر هذه المرة");
  const parsed=parseNewsArticleHtml(html,fu.toString());
  const body={ok:true,source,link:key,canonical:fu.toString(),...parsed,
    partial:!parsed.complete,failedSources:parsed.complete?[]:["article-body"]};
  if(body.complete) boundedSet(newsArticleCache,key,{at:Date.now(),body},200);
  return body;
}

let newsCache=null;
async function newsLookup(force=false){
  if(!force&&newsCache&&Date.now()-newsCache.at<(newsCache.ttl||30*60*1000)) return newsCache.body;
  const settled=await Promise.allSettled(NEWS_FEEDS.map(async f=>{
    const res=await fetchTimeout(f.url,{headers:{"User-Agent":UA,Accept:"application/rss+xml,application/xml,text/xml"}},8000);
    if(!res.ok) throw new Error(`${f.source} HTTP ${res.status}`);
    return parseNewsFeed(await res.text(),f.source);
  }));
  const failedSources=NEWS_FEEDS.filter((f,i)=>settled[i].status!=="fulfilled").map(f=>f.source);
  if(failedSources.length===NEWS_FEEDS.length) throw new Error("تعذّر جلب الأخبار الآن — ستظهر القائمة المحفوظة");
  const seen=new Set(),items=[];
  for(const r of settled){ if(r.status!=="fulfilled") continue;
    for(const it of r.value){
      const k=it.link.replace(/[?#].*$/,"").toLowerCase();
      const tk=normU(it.title);
      if(seen.has(k)||(tk&&seen.has(tk))) continue;
      seen.add(k); if(tk) seen.add(tk); items.push(it);
    } }
  items.sort((a,b)=>b.publishedAt.localeCompare(a.publishedAt));
  const body={ok:true,source:"publisher-rss",updatedAt:new Date().toISOString(),
    sources:NEWS_FEEDS.map(f=>f.source),total:items.length,returned:Math.min(items.length,60),
    truncated:items.length>60,items:items.slice(0,60),
    ...completeness(failedSources,items.length>0)};
  if(items.length) newsCache={at:Date.now(),body,ttl:body.complete?30*60*1000:60*1000};
  return body;
}

/* ===== v167 /awards: awards-season headlines, self-updating =====
   Same publisher RSS as /news, awards evidence only: Oscars /
   Emmys / Golden Globes / BAFTA / Cannes / Venice / Berlinale /
   festival prizes / nominees / winners. Rumours, predictions and
   listicles excluded. 7-day window (awards news is not hourly),
   every item carries source + real publication date + link. */
const AWARDS_RE=/\b(oscars?|academy awards|emmys?|golden globes?|bafta|cannes|venice film festival|berlinale|berlin film festival|toronto international film festival|sundance|telluride|critics choice|screen actors guild|actor awards|palme d|golden lion|golden bear|golden shell|awards season|nominees|nominations|shortlist)\b/i;
const AWARDS_EXCLUDE=/\b(rumor|rumour|leak|leaked|reportedly|predictions?|predicted|odds|ranked|ranking|things you|quiz|review|recap|might|could)\b/i;
/* v169 (Ahmad 16:47 «هو طبيعي الخبر ده يبقى جاي في الجوايز ولا» —
   Clint Eastwood obituary inside «حديث الجوائز»): GENERAL rule.
   The STORY must be about an award, not merely mention one. Root
   cause: the old test ran over title+summary, so an obituary whose
   summary recited his Academy Awards qualified. Now: (1) a
   non-awards story type in the headline (death/tribute/birthday/
   interview/trailer/casting/box office/release/filming/sequel…)
   is never awards news, even «Oscar winner X dies» — that belongs
   in «حديث السينما»; (2) ceremony/festival evidence must be in
   the HEADLINE, a summary-only mention never qualifies; (3) a
   headline awards action (wins/nominated/shortlist…) qualifies
   only with a ceremony or award category as its object. */
const AWARDS_NON_STORY=/\b(dead|dies|died|death|obituary|passes away|passed away|tribute|remembered|in memoriam|legacy|birthday|turns \d+|interview|trailer|teaser|casting|cast as|joins the cast|box office|release date|filming|production begins|sequel|prequel|spin-?off|renewed|renewal|streaming|premiere date)\b/i;
const AWARDS_ACTION=/\b(wins?|won|winner|winners|takes home|awarded|nominated|nominees|nominations|shortlist|longlist)\b/i;
const AWARDS_CATEGORY=/\b(best (picture|film|director|actor|actress|supporting|screenplay|animated|international|documentary|series|drama|comedy)|palme d|golden (lion|bear|shell|globe)|grand prix|jury prize|audience award|people's choice)\b/i;
export function awardsCategory(title,summary=""){
  const head=String(title||""), body=String(summary||"");
  if(AWARDS_EXCLUDE.test(head)) return null;
  if(AWARDS_NON_STORY.test(head)) return null;
  const ceremonyInHead=AWARDS_RE.test(head);
  const actionInHead=AWARDS_ACTION.test(head);
  if(!ceremonyInHead && !(actionInHead && (AWARDS_RE.test(body)||AWARDS_CATEGORY.test(head)))) return null;
  if(/\b(wins?|won|winner|winners|takes home|awarded)\b/i.test(head)) return "winner";
  if(/\b(nominees|nominations|nominated|shortlist|longlist)\b/i.test(head)) return "nominee";
  return "awards";
}
export function parseAwardsFeed(xml,source,now=Date.now()){
  const out=[];
  for(const m of String(xml||"").matchAll(/<item(?:\s[^>]*)?>([\s\S]*?)<\/item>/gi)){
    const b=m[1];
    const title=xmlText(b,"title");
    const link=xmlText(b,"link");
    const ts=Date.parse(xmlText(b,"pubDate")||xmlText(b,"dc:date"));
    if(!title||!/^https?:\/\//.test(link)||!Number.isFinite(ts)) continue;
    if(ts<now-7*24*3600*1000||ts>now+2*3600*1000) continue;
    const rawSummary=xmlText(b,"description");
    const category=awardsCategory(title,rawSummary);
    if(!category) continue;
    const img=(b.match(/<media:(?:content|thumbnail)[^>]+url=["']([^"']+)["']/i)
      ||b.match(/<enclosure[^>]+url=["']([^"']+)["'][^>]*type=["']image/i)
      ||b.match(/<img[^>]+src=["']([^"']+)["']/i))?.[1]||null;
    /* 2026-12-24 (Ahmad: «الخبر من جواه فاضي»): the detail page had
       only a 240-char stub. Carry the publisher's full feed body
       (content:encoded when present) so MMZ can show the whole
       translated article; summary stays the short card line. */
    const encoded=xmlText(b,"content:encoded",true);
    const feedBlocks=encoded?extractNewsBlocks(encoded):[];
    const feedBody=feedBlocks.join("\n\n").trim();
    const summaryFull=decodeEntities(rawSummary)||feedBody;
    out.push({title,link:httpsUrl(link),source,category,publishedAt:new Date(ts).toISOString(),
      summary:summaryFull.slice(0,600)||null,summaryTruncated:summaryFull.length>600,
      body:feedBody||null,bodyComplete:newsBodyComplete(feedBlocks,feedBody,summaryFull),
      image:img&&/^https?:\/\//.test(img)?httpsUrl(decodeEntities(img)):null});
  }
  return out;
}
let awardsCache=null;
async function awardsLookup(force=false){
  if(!force&&awardsCache&&Date.now()-awardsCache.at<(awardsCache.ttl||30*60*1000)) return awardsCache.body;
  const settled=await Promise.allSettled(NEWS_FEEDS.map(async f=>{
    const res=await fetchTimeout(f.url,{headers:{"User-Agent":UA,Accept:"application/rss+xml,application/xml,text/xml"}},8000);
    if(!res.ok) throw new Error(`${f.source} HTTP ${res.status}`);
    return parseAwardsFeed(await res.text(),f.source);
  }));
  const failedSources=NEWS_FEEDS.filter((f,i)=>settled[i].status!=="fulfilled").map(f=>f.source);
  if(failedSources.length===NEWS_FEEDS.length) throw new Error("تعذّر جلب أخبار الجوائز الآن — ستظهر القائمة المحفوظة");
  const seen=new Set(),items=[];
  for(const r of settled){ if(r.status!=="fulfilled") continue;
    for(const it of r.value){
      const k=it.link.replace(/[?#].*$/,"").toLowerCase();
      const tk=normU(it.title);
      if(seen.has(k)||(tk&&seen.has(tk))) continue;
      seen.add(k); if(tk) seen.add(tk); items.push(it);
    } }
  items.sort((a,b)=>b.publishedAt.localeCompare(a.publishedAt));
  const body={ok:true,source:"publisher-rss-awards",updatedAt:new Date().toISOString(),
    sources:NEWS_FEEDS.map(f=>f.source),total:items.length,returned:Math.min(items.length,40),
    truncated:items.length>40,items:items.slice(0,40),
    ...completeness(failedSources,items.length>0)};
  if(items.length) awardsCache={at:Date.now(),body,ttl:body.complete?30*60*1000:60*1000};
  return body;
}

/* ===== v110 /search + /releases (Ahmad 23:48-23:52) =====
   ROOT CAUSE of «Sam Esmail» as a title: client search used Wikipedia
   generator=search, which returns PERSON pages too (director page
   matched «Panic Carefully», its pageimage was the film poster, and
   pg.title became the suggestion title). IMDb mainSearch with
   type:TITLE returns only titles, with year/releaseDate/poster/
   genres/production stage — verified live 2026-12-22:
   Panic Carefully tt34900169, 2027-04-09, Crime/Thriller,
   stage Post-production.
   /releases: the SITE itself keeps «صدر حديثًا وقادم» current —
   IMDb comingSoon (MOVIE+TV, anticipated order) + most-popular
   charts filtered to the last 45 days for «صدر حديثًا» + AniList
   not-yet-released anime by popularity. No secret keys. Stage is
   IMDb productionStatus.currentProductionStage verbatim-mapped;
   unknown stays null (honest «لم يصدر بعد»). */
const REL_FIELDS=`id titleText{text} originalTitleText{text}
  akas(first:30){edges{node{text country{id} language{id}}}}
  countriesOfOrigin{countries{id text}} spokenLanguages{spokenLanguages{id text}}
  releaseYear{year}
  titleType{id text} releaseDate{day month year} primaryImage{url}
  ratingsSummary{aggregateRating voteCount}
  titleGenres{genres{genre{text}}}
  productionStatus{currentProductionStage{text}}
  plot{plotText{plainText}}`;
/* v383 light suggestion fields: identity/poster/genres/stage/
   origin preserved, plot+ratings+30 AKAs dropped (detail fetches
   full data on open) so weak-network search answers sooner. */
const SEARCH_FIELDS=`id titleText{text} originalTitleText{text}
  akas(first:10){edges{node{text country{id} language{id}}}}
  countriesOfOrigin{countries{id text}} spokenLanguages{spokenLanguages{id text}}
  releaseYear{year}
  titleType{id text} releaseDate{day month year} primaryImage{url}
  titleGenres{genres{genre{text}}}
  productionStatus{currentProductionStage{text}}`;
const stageOf=t=>{
  const st=String(t?.productionStatus?.currentProductionStage?.text||"").toLowerCase();
  if(/released/.test(st)) return "released";
  if(/completed/.test(st)) return "finished";
  if(/post/.test(st)) return "post";
  if(/pre|script|pitch|announced|development/.test(st)) return "pre";
  if(/filming|in production|production$/.test(st)) return "filming";
  return null;
};
export const UNRELEASED_STAGES=new Set(["pre","filming","post","finished"]);
export const isUnreleasedStage=stage=>UNRELEASED_STAGES.has(String(stage||""));
export function identityPayloadYear(t){
  return t?.releaseYear?.year??t?.releaseDate?.year??null;
}
export function identityReleaseDate(t){
  const rd=t?.releaseDate;
  return rd?.year&&rd?.month&&rd?.day
    ?`${rd.year}-${String(rd.month).padStart(2,"0")}-${String(rd.day).padStart(2,"0")}`:null;
}
const typeOf=t=>normalizeTitleType(t?.titleType?.id)||"movie";
/* v115 (Ahmad 00:18): «الفيلم عنوانه بالانجليزي لو متوفر» — IMDb
   titleText is the ORIGINAL-language title (En nombre de otro);
   the verified English display title lives in akas (Proxies,
   language en / US-GB-XWW). Prefer it for display, keep the
   original for lookup. Year = release year (The Real Finding
   Nemo: releaseYear 2026 but releases 21 Jan 2027). */
function englishTitleOf(t){ return titleEvidenceOf(t).englishTitle; }
function mapReleaseTitle(t,extra={}){
  if(!t?.id||!t.titleText?.text) return null;
  const rd=t.releaseDate;
  const ev=titleEvidenceOf(t);
  return { imdbId:t.id, ...ev,
    /* year is the work's release/production year; a future or
       re-release date never rewrites it (releaseDate carries that). */
    year:t.releaseYear?.year??rd?.year??null,
    productionYear:t.releaseYear?.year??null,
    releaseYear:rd?.year??t.releaseYear?.year??null,
    type:typeOf(t),titleType:t.titleType?.id||null,
    releaseDate:rd?.year&&rd?.month&&rd?.day?`${rd.year}-${String(rd.month).padStart(2,"0")}-${String(rd.day).padStart(2,"0")}`:null,
    poster:t.primaryImage?.url||null,
    genres:(t.titleGenres?.genres||[]).map(g=>g?.genre?.text).filter(Boolean),
    /* Origin evidence for detail + عربي وآسيوي/تركي filters:
       production countries and spoken languages SEPARATELY
       (co-productions keep every country; AKA distribution
       countries never pose as origin). */
    ...originOf(t),
    imdbRating:t.ratingsSummary?.aggregateRating??null,
    votes:t.ratingsSummary?.voteCount??null,
    stage:stageOf(t),
    plot:t.plot?.plotText?.plainText||null, ...extra };
}
const SEARCH_TYPES=new Set(["movie","tvSeries","tvMiniSeries","tvMovie","tvSpecial","short","video"]);
/* 2026-12-26 (Coyote vs. Acme Arabic poster; Ahmad: does the user's
   location change poster language?): IMDb localizes primaryImage AND
   titleText by x-imdb-user-country — EG/SA return the Arabic release
   poster, US/GB the English famous one (verified live tt1756855).
   The proxy hardcoded EG, so EVERY user got Egypt-localized art and
   changing location in the app changed nothing. Canonical rule now:
   every poster-bearing IMDb query asks as US, so the famous
   English/display poster is the same for every user everywhere;
   where-to-watch/cinemas alone follow the user's country. */
/* 2026-12-28 (Ahmad: «باظت خالص» — «لا في فيلم عربي بالاسم ده»):
   the film is «ليلة باظت خالص» (2026). Root causes were general:
   (1) wbsearchentities is PREFIX-only, so a contained partial
   title never matched; (2) a recent Arabic film with a Wikidata
   item + elCinema id but NO IMDb id yet was dropped when IMDb
   search by its English label found nothing. Arabic search now
   discovers by prefix AND contained label (Wikidata Cirrus
   inlabel) AND Arabic-Wikipedia intitle -> Wikidata item, ranks
   exact > prefix > contained phrase > all tokens > fuzzy token,
   resolves to IMDb when identity exists, and otherwise returns
   the identity-proven work itself (Wikidata/elCinema/TMDB id,
   Arabic title, year/date/type) — never an invented neighbour.
   TMDB Arabic title search joins when its key exists. */
export const arabicTitleKey=s=>String(s||"").trim().replace(/\s+/g," ")
  .normalize("NFD").replace(/[\u0300-\u036f\u064b-\u0655\u0670\u0674\u0640]/g,"")
  .replace(/[إأآ]/g,"ا").replace(/ى/g,"ي").replace(/ة/g,"ه")
  .replace(/ؤ/g,"و").replace(/ئ/g,"ي").toLowerCase();
export function arabicTitleScore(query,title){
  const q=arabicTitleKey(query), t=arabicTitleKey(title);
  if(!q||!t) return null;
  if(t===q) return 0;
  if(t.startsWith(q)) return 1;
  if(t.includes(q)) return 2;
  const qt=q.split(" ").filter(Boolean), tt=t.split(" ").filter(Boolean);
  if(qt.length&&qt.every(x=>tt.some(y=>y===x||y.startsWith(x)||x.startsWith(y)))) return 3;
  const near=(a,b)=>{ if(Math.abs(a.length-b.length)>1||Math.min(a.length,b.length)<3) return false;
    let prev=Array.from({length:b.length+1},(_,i)=>i);
    for(let i=1;i<=a.length;i++){ const cur=[i];
      for(let j=1;j<=b.length;j++)
        cur[j]=Math.min(prev[j]+1,cur[j-1]+1,prev[j-1]+(a[i-1]===b[j-1]?0:1));
      prev=cur; }
    return prev[b.length]<=1; };
  if(qt.length&&qt.every(x=>tt.some(y=>y===x||near(x,y)))) return 4;
  return null;
}
export function parseElCinemaWork(html,id){
  const h=String(html||"");
  const meta=prop=>{ const m=h.match(new RegExp(`<meta[^>]+property=["']${prop}["'][^>]+content=["']([^"']+)["']`,"i"))
    ||h.match(new RegExp(`<meta[^>]+content=["']([^"']+)["'][^>]+property=["']${prop}["']`,"i"));
    return m?decodeEntities(m[1]).trim():null; };
  const ogTitle=meta("og:title"), poster=meta("og:image"), ogType=meta("og:type");
  if(!ogTitle||!/^\d+$/.test(String(id||""))) return null;
  const ym=ogTitle.match(/\b(19|20)\d{2}\b/);
  return {title:ogTitle.replace(/^(?:فيلم|مسلسل|Movie|TV Series)\s*-\s*/i,"")
      .replace(/\s*-\s*(?:19|20)\d{2}.*$/,"").trim(),
    year:ym?Number(ym[0]):null,
    type:/tv|series/i.test(ogType||"")||/^مسلسل/.test(ogTitle)?"series":"movie",
    poster:poster&&/^https:\/\/media\d+\.elcinema\.com\//i.test(poster)?poster:null};
}
const TMDB_GENRE_AR={28:"Action",12:"Adventure",16:"Animation",35:"Comedy",80:"Crime",
  99:"Documentary",18:"Drama",10751:"Family",14:"Fantasy",36:"History",27:"Horror",
  10402:"Music",9648:"Mystery",10749:"Romance",878:"Science Fiction",10770:"TV Movie",
  53:"Thriller",10752:"War",37:"Western",10759:"Action & Adventure",10762:"Kids",
  10763:"News",10764:"Reality",10765:"Sci-Fi & Fantasy",10766:"Soap",10767:"Talk",
  10768:"War & Politics"};
export function mapTmdbArabicSearch(results,kind,query){
  const out=[];
  for(const x of Array.isArray(results)?results:[]){
    if(!x?.id) continue;
    const names=[x.title,x.name,x.original_title,x.original_name].filter(Boolean);
    const scored=names.map(n=>({n,score:arabicTitleScore(query,n)}))
      .filter(v=>v.score!=null).sort((a,b)=>a.score-b.score);
    if(!scored.length) continue;
    const date=x.release_date||x.first_air_date||null;
    const year=date?Number(String(date).slice(0,4))||null:null;
    const original=x.original_title||x.original_name||null;
    out.push({id:`tmdb-${kind}-${x.id}`,title:scored[0].n,
      originalTitle:original&&original!==scored[0].n?original:null,
      year,productionYear:year,releaseYear:year,
      releaseDate:/^\d{4}-\d{2}-\d{2}$/.test(String(date||""))?date:null,
      type:kind==="tv"?"series":"movie",
      poster:/^\/[\w.\-]+$/.test(String(x.poster_path||""))
        ?`https://image.tmdb.org/t/p/w500${x.poster_path}`:null,
      genres:(x.genre_ids||[]).map(id=>TMDB_GENRE_AR[id]).filter(Boolean),
      countries:Array.isArray(x.origin_country)?x.origin_country.filter(c=>/^[A-Z]{2}$/.test(c)):[],
      languages:x.original_language?[x.original_language]:[],
      imdbId:null,imdbRating:null,votes:null,
      tmdbRating:typeof x.vote_average==="number"?x.vote_average:null,
      stage:date&&date<=new Date().toISOString().slice(0,10)?"released":null,
      ext:{tmdb:String(x.id)},_score:scored[0].score,_source:"tmdb-arabic"});
  }
  return out;
}
async function arabicSearchItems(query,env){
  const failedSources=[];
  const getJson=async(url,ms=4500)=>{ try{
      const r=await fetchTimeout(url,{headers:{"User-Agent":"MMZ/1.0 (movie app; arabic title search)"}},ms);
      if(!r.ok) return null;
      return await r.json().catch(()=>null);
    }catch{ return null; } };
  /* Discovery in parallel: prefix labels, contained labels, and
     Arabic-Wikipedia article titles (which carry the Wikidata id).
     Any one source failing never empties the others. */
  const [prefixRes,containedRes,wikiRes,tmdbMovieRes,tmdbTvRes]=await Promise.all([
    getJson("https://www.wikidata.org/w/api.php?action=wbsearchentities&language=ar&limit=10&format=json&search="+encodeURIComponent(query)),
    getJson("https://www.wikidata.org/w/api.php?action=query&list=search&srlimit=12&format=json&srsearch="+encodeURIComponent(`inlabel:"${query.replace(/"/g,"")}"`)),
    getJson("https://ar.wikipedia.org/w/api.php?action=query&generator=search&gsrlimit=8&prop=pageprops&format=json&gsrsearch="+encodeURIComponent(`intitle:"${query.replace(/"/g,"")}"`)),
    env?.TMDB_API_KEY?tmdbJson(`/search/movie?query=${encodeURIComponent(query)}&language=ar-EG&region=EG&include_adult=false`,env).catch(()=>null):Promise.resolve(null),
    env?.TMDB_API_KEY?tmdbJson(`/search/tv?query=${encodeURIComponent(query)}&language=ar-EG&include_adult=false`,env).catch(()=>null):Promise.resolve(null),
  ]);
  if(!prefixRes&&!containedRes&&!wikiRes) failedSources.push("wikidata-arabic");
  const order=new Map(); let seq=0;
  const note=id=>{ if(/^Q\d+$/.test(String(id||""))&&!order.has(id)) order.set(id,seq++); };
  for(const h of prefixRes?.search||[]) note(h.id);
  for(const h of containedRes?.query?.search||[]) note(h.title);
  for(const pg of Object.values(wikiRes?.query?.pages||{})) note(pg?.pageprops?.wikibase_item);
  const tmdbItems=[...mapTmdbArabicSearch(tmdbMovieRes?.results,"movie",query),
    ...mapTmdbArabicSearch(tmdbTvRes?.results,"tv",query)];
  if(env?.TMDB_API_KEY&&!tmdbMovieRes&&!tmdbTvRes) failedSources.push("tmdb-arabic");
  const cands=[];
  if(order.size){
    const ids=[...order.keys()].slice(0,16);
    const er=await getJson("https://www.wikidata.org/w/api.php?action=wbgetentities&props=labels|aliases|claims&languages=en|ar&format=json&ids="+ids.join("|"),6000);
    if(!er) failedSources.push("wikidata-arabic");
    const ents=er?.entities||{};
    const SCREEN=new Map([["Q11424","movie"],["Q506240","movie"],["Q24862","movie"],
      ["Q5398426","series"],["Q15416","series"],["Q581714","anime"],["Q29168811","movie"]]);
    for(const id of ids){
      const e=ents[id]; if(!e) continue;
      const types=(e.claims?.P31||[]).map(c=>c?.mainsnak?.datavalue?.value?.id).filter(Boolean);
      if(types.includes("Q4167410")) continue; /* disambiguation */
      const imdb=(e.claims?.P345||[])[0]?.mainsnak?.datavalue?.value||null;
      const elcinema=(e.claims?.P3135||[])[0]?.mainsnak?.datavalue?.value||null;
      const ttImdb=typeof imdb==="string"&&/^tt\d+$/.test(imdb)?imdb:null;
      const elId=/^\d+$/.test(String(elcinema||""))?String(elcinema):null;
      const dateClaim=(e.claims?.P577||[]).map(c=>c?.mainsnak?.datavalue?.value?.time)
        .filter(t=>typeof t==="string").sort()[0]||null;
      const releaseDate=dateClaim?dateClaim.replace(/^\+/,"").slice(0,10):null;
      const screenType=types.map(t=>SCREEN.get(t)).find(Boolean)||null;
      if(!screenType&&!(elId&&releaseDate)&&!(ttImdb&&elId)) continue;
      const ar=e.labels?.ar?.value||null, en=e.labels?.en?.value||null;
      const arNames=[ar,...(e.aliases?.ar||[]).map(a=>a?.value)].filter(Boolean);
      const scored=arNames.map(n=>({n,score:arabicTitleScore(query,n)}))
        .filter(v=>v.score!=null).sort((a,b)=>a.score-b.score);
      if(!scored.length) continue;
      const originQ=(e.claims?.P495||[])[0]?.mainsnak?.datavalue?.value?.id||null;
      const langQ=(e.claims?.P364||[])[0]?.mainsnak?.datavalue?.value?.id||null;
      cands.push({qid:id,en,ar:scored[0].n,score:scored[0].score,order:order.get(id),
        imdb:ttImdb,elcinema:elId,type:screenType||"movie",
        year:releaseDate?Number(releaseDate.slice(0,4))||null:null,releaseDate,
        origin:{Q79:"EG",Q878:"AE",Q851:"SA",Q30:"US",Q145:"GB",Q142:"FR",Q183:"DE",Q668:"IN",Q817:"KW",Q846:"QA",Q1028:"MA",Q43:"TR",Q17:"JP",Q884:"KR",Q801:"IL",Q810:"JO",Q822:"LB",Q858:"SY",Q796:"IQ",Q794:"IR",Q1025:"MR",Q1006:"LY",Q948:"TN",Q262:"DZ",Q625:"SD",Q1041:"YE",Q805:"PS"}[originQ]||null,
        language:{Q13955:"ar",Q1860:"en",Q256:"tr",Q9168:"fa"}[langQ]||null});
    }
  }
  cands.sort((a,b)=>a.score-b.score||a.order-b.order);
  const out=[], seen=new Set();
  const pushItem=(item,score,sourceOrder)=>{
    const key=item.imdbId||item.id||(arabicTitleKey(item.title)+"|"+(item.year||"")+"|"+item.type);
    if(seen.has(key)) return false;
    /* same work from two identities (Wikidata + TMDB) = one row */
    const dup=out.find(x=>arabicTitleKey(x.title)===arabicTitleKey(item.title)
      &&x.type===item.type&&(!x.year||!item.year||Math.abs(x.year-item.year)<=1));
    if(dup){ dup.poster=dup.poster||item.poster; dup.genres=dup.genres?.length?dup.genres:item.genres;
      dup.ext={...(item.ext||{}),...(dup.ext||{})}; return false; }
    seen.add(key); out.push({...item,_score:score,_order:sourceOrder}); return true;
  };
  /* IMDb-backed candidates resolve to the exact IMDb work. */
  const imdbIds=[...new Set(cands.map(c=>c.imdb).filter(Boolean))];
  if(imdbIds.length){
    const data=await graphql(`query($ids:[ID!]!){ titles(ids:$ids){ ${REL_FIELDS} } }`,{ids:imdbIds},"US",10000).catch(()=>null);
    for(const t of data?.titles||[]){
      const c=cands.find(x=>x.imdb===t.id); const m=mapReleaseTitle(t);
      if(m&&c) pushItem({...m,title:c.ar,originalTitle:c.en||m.originalTitle,
        englishTitle:c.en||m.title,ext:{imdb:t.id,wikidata:c.qid,
          ...(c.elcinema?{elcinema:c.elcinema}:{})}},c.score,c.order);
    }
  }
  for(const c of cands){
    if(out.length>=10) break;
    if(c.imdb&&seen.has(c.imdb)) continue;
    let found=false;
    if(c.en){
      /* romanization variants as search terms: IMDb indexes
         Zeaab El Gabal, mainSearch("Ze'ab El Gabal") returns
         unrelated works, mainSearch("Zeab El Gabal") finds it. */
      const terms=[...new Set([c.en,c.en.replace(/['\u2019]/g,""),c.en.replace(/-/g," ")])];
      for(const term of terms){
        if(found) break;
        const data=await graphql(
          `query SearchTitles($q:String!){ mainSearch(first:12, options:{searchTerm:$q, type:TITLE}){ edges{ node{ entity{ ... on Title{ ${SEARCH_FIELDS} } } } } } }`,
          {q:term},"US",10000).catch(()=>null);
        for(const e of data?.mainSearch?.edges||[]){
          const t=e?.node?.entity; if(!t||!SEARCH_TYPES.has(String(t.titleType?.id||""))) continue;
          const names=[t.titleText?.text,t.originalTitleText?.text,...(t.akas?.edges||[]).map(x=>x?.node?.text)].filter(Boolean);
          const squash=x=>normU(x).replace(/\s+/g,"");
          const near=(a,b)=>{ const x=squash(a),y=squash(b);
            if(x===y) return true;
            if(Math.abs(x.length-y.length)>2||Math.min(x.length,y.length)<6) return false;
            let prev=Array.from({length:y.length+1},(_,i)=>i);
            for(let i=1;i<=x.length;i++){ const cur=[i];
              for(let j=1;j<=y.length;j++)
                cur[j]=Math.min(prev[j]+1,cur[j-1]+1,prev[j-1]+(x[i-1]===y[j-1]?0:1));
              prev=cur; }
            return prev[y.length]<=2; };
          const m0=mapReleaseTitle(t);
          const yearOk=!c.year||!m0?.year||Math.abs(m0.year-c.year)<=1;
          const nameOk=yearOk&&(names.some(n=>normU(n)===normU(c.en))
            ||(c.origin&&(m0?.countries||[]).includes(c.origin)&&names.some(n=>near(n,c.en))));
          if(!nameOk) continue;
          const m=mapReleaseTitle(t);
          if(m) found=pushItem({...m,title:c.ar,originalTitle:c.en,
            englishTitle:m.title,ext:{imdb:m.imdbId,wikidata:c.qid,
              ...(c.elcinema?{elcinema:c.elcinema}:{})}},c.score,c.order);
          break;
        }
      }
    }
    if(found) continue;
    /* Identity-proven Arabic work absent from IMDb (recent Egyptian
       cinema): return the work itself from Wikidata/elCinema —
       Arabic title, real year/date/type — never drop it, never
       invent ratings/poster. elCinema og art is used only when
       its page title + year prove the same work. */
    /* No elCinema page fetch inside search: identity is already
       proven by Wikidata/elCinema id, and the sequential page
       fetch starved the phone search timeout (2026-12-28).
       Poster pipeline fills art after the suggestion paints. */
    const poster=null;
    pushItem({id:c.qid,title:c.ar,originalTitle:c.en||null,englishTitle:c.en||null,
      year:c.year,productionYear:c.year,releaseYear:c.year,releaseDate:c.releaseDate,
      type:c.type,poster,genres:[],countries:c.origin?[c.origin]:[],
      languages:c.language?[c.language]:(c.origin?["ar"]:[]),
      imdbId:c.imdb,imdbRating:null,votes:null,
      stage:c.releaseDate&&c.releaseDate<=new Date().toISOString().slice(0,10)?"released":null,
      ext:{wikidata:c.qid,...(c.elcinema?{elcinema:c.elcinema}:{}),
        ...(c.imdb?{imdb:c.imdb}:{})}},c.score,c.order);
  }
  for(const item of tmdbItems) pushItem(item,item._score,100+out.length);
  out.sort((a,b)=>a._score-b._score||a._order-b._order);
  return {items:out.slice(0,8).map(({_score,_order,_source,...item})=>item),
    failed:failedSources.length>0,failedSources:[...new Set(failedSources)]};
}
async function searchLookup(q,env){
  const query=String(q||"").trim().slice(0,120);
  if(query.length<2) throw Object.assign(new Error("اكتب حرفين على الأقل للبحث"),{status:400});
  /* Arabic discovery and IMDb mainSearch in parallel — sequential
     fan-out outlived the phone client timeout (2026-12-28). */
  const [arabicRes,data]=await Promise.all([
    /[\u0600-\u06FF]/.test(query)?arabicSearchItems(query,env):Promise.resolve({items:[],failed:false}),
    graphql(
    `query SearchTitles($q:String!){ mainSearch(first:12, options:{searchTerm:$q, type:TITLE}){ edges{ node{ entity{ ... on Title{ ${SEARCH_FIELDS} } } } } } }`,
    {q:query},"US",8000).catch(()=>null)]);
  const arabic=arabicRes.items;
  const items=[...arabic];
  for(const e of data?.mainSearch?.edges||[]){
    const t=e?.node?.entity; if(!t||!SEARCH_TYPES.has(String(t.titleType?.id||""))) continue;
    /* Arabic-script query: IMDb mainSearch returns unrelated
       neighbours (الحلمية -> Goal!/Extraordinary Attorney Woo).
       A direct hit joins only when its title/original/AKA itself
       matches the Arabic query — no junk under the real work. */
    if(/[\u0600-\u06FF]/.test(query)){
      const names=[t.titleText?.text,t.originalTitleText?.text,
        ...(t.akas?.edges||[]).map(x=>x?.node?.text)].filter(Boolean);
      if(!names.some(n=>arabicTitleScore(query,n)!=null)) continue;
    }
    const m=mapReleaseTitle(t);
    if(m&&!items.some(x=>x.imdbId===m.imdbId)) items.push(m);
    if(items.length>=12) break;
  }
  const failedSources=arabicRes.failedSources||(arabicRes.failed?["wikidata-arabic"]:[]);
  return {ok:true,source:arabic.length?"wikidata-arabic+imdb-search":"imdb-search",query,
    total:items.length,returned:Math.min(items.length,8),truncated:items.length>8,
    items:items.slice(0,8),...completeness(failedSources,items.length>0)};
}

/* v178 ROOT RULE: manga/light-novel/book covers are never screen
   posters. Wikipedia's main article for an adapted work is often
   the MANGA article (Frieren, Spy x Family) whose pageimage is the
   volume cover; a loose /anime/ description hint let it through.
   Anime art comes from AniList type:ANIME first, then animation-
   proven TVMaze/iTunes/IMDb; print pages/URLs are rejected. */
export const PRINT_COVER_RE=/(?:manga|manhwa|manhua|light[-_ ]?novel|graphic[-_ ]?novel|comic[-_ ]?book|tankobon|tankōbon|book[-_ ]?cover|novel[-_ ]?cover|manga[-_ ]?cover|[-_/ ]vol(?:ume)?[-_. ]?\d+\b)/i;
export const isPrintCover=u=>{ try{ return PRINT_COVER_RE.test(decodeURIComponent(String(u||""))); }
  catch{ return PRINT_COVER_RE.test(String(u||"")); } };
/* v178 (Ahmad 20:23): «English poster» = title WRITTEN IN ENGLISH
   on the poster. A Wikipedia pageimage proves nothing: Gladiator
   got a Roman mosaic, Chef a painting, Evangelion a logo. Wiki art
   counts only when the FILE says poster/theatrical/key-art and the
   page IS the screen work (film/series/anime description). */
export const WIKI_POSTER_FILE_RE=/(?:poster|theatrical|key[_ -]?art)/i;
export const WRONG_ART_FILE_RE=/(?:painting|mosaic|logo|wordmark|title[_ -]?card|screenshot|screen[_ -]?capture|film[_ -]?still|ui[_ -]?(?:overlay|screenshot|capture)|save[_ -]?delete)/i;
/* UI-screenshot art is never a poster, whatever host serves it:
   a file that names itself a screenshot/screen-capture/UI overlay
   (or the Save/Delete dialog motif) is rejected by provenance.
   Opaque CDN paths carry no such proof, so TMDB ranking below
   also prefers the primary/community-voted famous poster over a
   merely larger UI-motif variant, and verified clean art can be
   pinned by exact work identity (Artificial 2026). */
export const UI_SCREENSHOT_ART_RE=/(?:screenshot|screen[_ -]?capture|ui[_ -]?(?:overlay|screenshot|capture)|save[_ -]?delete)/i;
export const isUiScreenshotArt=u=>{ try{ return UI_SCREENSHOT_ART_RE.test(decodeURIComponent(String(u||""))); }
 catch{ return UI_SCREENSHOT_ART_RE.test(String(u||"")); } };
export const wikiArtUnproven=u=>{ if(!/wikimedia\.org/i.test(String(u||""))) return false;
 let f=String(u); try{ f=decodeURIComponent(f); }catch{}
 return WRONG_ART_FILE_RE.test(f)||!WIKI_POSTER_FILE_RE.test(f); };
export function wikiPosterOk(pg,name,type,year){
 const src=pg?.thumbnail?.source;
 if(!src||wikiArtUnproven(src)||isPrintCover(src)) return false;
 if(normU(String(pg.title||"").replace(/\s*\([^)]*\)\s*$/,""))!==normU(name)) return false;
 const hint=(String(pg.title||"")+" "+String(pg.description||"")).toLowerCase();
 if(/\b(manga|manhwa|manhua|light novel|novel|comic book|graphic novel)\b/.test(hint)) return false;
 if(type==="anime"&&!/anime (television series|tv series|film|feature film)|animated (film|television series|tv series|feature)|japanese animated/.test(hint)) return false;
 if(type==="movie"&&!/\b(film|movie)\b/.test(hint)) return false;
 if(type==="series"&&!/tv series|television/.test(hint)&&!/\(tv series\)/i.test(pg.title||"")) return false;
 /* v179: a missing year is not a match — same-name works of
    another decade passed whenever the page omitted its date. */
 const y=Number((hint.match(/\b(19|20)\d{2}\b/)||[])[0])||null;
 if(year&&(!y||Math.abs(y-year)>1)) return false;
 return true;
}
/* v179 strict iTunes identity, shared by /poster and release fill:
   kind must match the work (feature-movie art can never pose as a
   series — Ethos documentary DVD on the 2020 Turkish series), TV
   identity is the collection name, film identity the track name,
   FULL title only (never a colon prefix — Avatar film vs series),
   release year present and within ±1, animation genre proven for
   anime/animation works. */
export function itunesPosterMatch(x,names,year,type){
 if(!x?.artworkUrl100) return false;
 const media=type==="movie"?"movie":"tvShow";
 const nameOk=media==="movie"
   ?x.kind==="feature-movie"&&names.some(n=>normU(x.trackName||"")===normU(n))
   :/^tv-(episode|season)$/.test(x.kind||"")&&names.some(n=>normU(x.collectionName||"")===normU(n));
 if(!nameOk) return false;
 if(type==="anime"&&!/anime|animation/i.test(x.primaryGenreName||"")) return false;
 const y=Number(String(x.releaseDate||"").slice(0,4))||null;
 if(year&&(!y||Math.abs(y-year)>1)) return false;
 return true;
}
async function fillReleasePosters(items){
  /* anime items are re-provenanced even when IMDb supplied art:
     unknown-provenance anime art may be a manga cover. */
  const missing=items.filter(x=>x&&x.title&&(!x.poster||x.type==="anime")).slice(0,40);
  await mapLimit(missing,6,async x=>{
    const cleanPin=cleanPosterPin(x.title,x.year||null,x.type||"movie",{director:x.director||(x.directors||[]).join("|"),limitedReleaseDate:x.limitedReleaseDate||x.limitedIso||null});
    if(cleanPin){ x.poster=cleanPin.poster; x.posterSource="clean-official-poster";
      x.posterBand=cleanPin.band; x.posterBlur=false; x.posterWidth=cleanPin.width; return; }
    const ov=POSTER_OVERRIDES[normT(x.title)];
    if(ov&&!x.poster){ x.poster=ov; x.posterSource="official-key-art"; return; }
    const names=[...new Set([x.title,x.originalTitle].filter(Boolean))];
    const tries=[
      async()=>{ if(x.type!=="anime") return null;
        for(const n of names){ const ani=await anilistPoster(n,x.year).catch(()=>null);
          if(ani?.poster) return ani.poster; } return null; },
      async()=>{ if(x.type==="movie") return null;
        for(const n of names){ try{
          const r=await fetchTimeout("https://api.tvmaze.com/singlesearch/shows?q="+encodeURIComponent(n),{headers:{"User-Agent":"MMZ/1.0"}},6000);
          if(!r.ok) continue; const j=await r.json();
          if(normU(j.name||"")!==normU(n)) continue;
          if(x.type==="anime"&&!(j.genres||[]).some(g=>/anime|animation/i.test(g))) continue;
          const y=Number(String(j.premiered||"").slice(0,4))||null;
          if(x.year&&(!y||Math.abs(y-x.year)>1)) continue;
          if(j.image?.original||j.image?.medium) return j.image.original||j.image.medium;
        }catch{} } return null; },
      async()=>{ for(const n of names){ try{
          const r=await fetchTimeout("https://en.wikipedia.org/w/api.php?action=query&generator=search&gsrsearch="+encodeURIComponent(n+" "+(x.year||""))+"&gsrlimit=5&prop=pageimages|description&pilicense=any&pithumbsize=500&format=json",{headers:{"User-Agent":"MMZ/1.0 (movie app; poster lookup)"}},6000);
          if(!r.ok) continue;
          const pages=Object.values((await r.json())?.query?.pages||{}).sort((a,b)=>(a.index||9)-(b.index||9));
          const pg=pages.find(pg=>wikiPosterOk(pg,n,x.type,x.year));
          if(pg) return pg.thumbnail.source;
        }catch{} } return null; },
      async()=>{ if(x.type!=="movie") return null; /* v180: TV iTunes art is landscape */
        const media="movie";
        for(const n of names){ try{
          const r=await fetchTimeout("https://itunes.apple.com/search?term="+encodeURIComponent(n)+"&media="+media+"&country=US&limit=25",{headers:{"User-Agent":"MMZ/1.0"}},6000);
          if(!r.ok) continue; const res=(await r.json())?.results||[];
          const m=res.find(v=>itunesPosterMatch(v,names,x.year,x.type));
          if(m) return m.artworkUrl100.replace("100x100","600x600");
        }catch{} } return null; },
    ];
    /* v178 priority: AniList (anime) -> iTunes US (title written in
       English) -> TVMaze key art -> strict Wikipedia. Trailer
       thumbnails are stills, never posters — removed as a source. */
    const results=await Promise.all([tries[0],tries[3],tries[1],tries[2]].map(t=>t().catch(()=>null)));
    const u=results.find(v=>v&&!isPrintCover(v)&&!isUiScreenshotArt(v)&&!wikiArtUnproven(v));
    if(u){ x.poster=u; x.posterSource="filled"; }
    else if(x.type==="anime"&&!/s4\.anilist\.co/i.test(x.poster||"")) x.poster=null;
  });
}
let releasesCache=null;
async function releasesLookup(){
  if(releasesCache&&Date.now()-releasesCache.at<(releasesCache.ttl||6*3600*1000)) return releasesCache.body;
  const today=new Date(); const iso=d=>d.toISOString().slice(0,10);
  const todayIso=iso(today);
  const recentFrom=iso(new Date(Date.now()-45*86400000));
  const horizon=iso(new Date(Date.now()+400*86400000));
  const jobs=[
    graphql(`query($d:Date!){ comingSoon(first:60, comingSoonType:MOVIE, releasingOnOrAfter:$d){ edges{ node{ ${REL_FIELDS} } } } }`,{d:todayIso},"US",10000)
      .then(d=>(d?.comingSoon?.edges||[]).map((e,i)=>mapReleaseTitle(e.node,{anticipation:i+1}))),
    graphql(`query($d:Date!){ comingSoon(first:30, comingSoonType:TV, releasingOnOrAfter:$d){ edges{ node{ ${REL_FIELDS} } } } }`,{d:todayIso},"US",10000)
      .then(d=>(d?.comingSoon?.edges||[]).map((e,i)=>mapReleaseTitle(e.node,{anticipation:i+1}))),
    graphql(`{ chartTitles(first:60, chart:{chartType:MOST_POPULAR_MOVIES}){ edges{ node{ ${REL_FIELDS} } } } }`,{},"US",10000)
      .then(d=>(d?.chartTitles?.edges||[]).map(e=>mapReleaseTitle(e.node))),
    graphql(`{ chartTitles(first:40, chart:{chartType:MOST_POPULAR_TV_SHOWS}){ edges{ node{ ${REL_FIELDS} } } } }`,{},"US",10000)
      .then(d=>(d?.chartTitles?.edges||[]).map(e=>mapReleaseTitle(e.node))),
    (async()=>{ // AniList anticipated anime (no key); failure = empty, never fatal
      const data=await anilistGql(`query{Page(page:1,perPage:20){media(type:ANIME,status:NOT_YET_RELEASED,sort:POPULARITY_DESC){id title{english romaji} startDate{year month day} seasonYear format coverImage{extraLarge large medium} genres popularity averageScore description(asHtml:false)}}}`);
      return (data?.Page?.media||[]).map((m,i)=>{
        const sd=m.startDate;
        return {imdbId:null,title:m.title?.english||m.title?.romaji,originalTitle:m.title?.romaji&&m.title.romaji!==m.title?.english?m.title.romaji:null,englishTitle:m.title?.english||null,akaTitles:m.title?.romaji&&m.title.romaji!==m.title?.english?[m.title.romaji]:[],year:m.seasonYear||sd?.year||null,
          type:"anime",format:m.format||null,releaseDate:sd?.year&&sd?.month&&sd?.day?`${sd.year}-${String(sd.month).padStart(2,"0")}-${String(sd.day).padStart(2,"0")}`:null,
          poster:(()=>{ const c=m.coverImage?.extraLarge||m.coverImage?.large||m.coverImage?.medium||null; return c&&!/\/default\.(?:jpg|png)/i.test(c)?c:null; })(),genres:m.genres||[],
          imdbRating:null,votes:null,anilistScore:m.averageScore??null,anilistPopularity:m.popularity??null,
          ext:m.id?{anilist:m.id}:null,stage:null,origin:"japanese",anticipation:i+1,
          plot:String(m.description||"").replace(/<[^>]+>/g,"").trim()||null};
      }).filter(x=>x.title);
    })(),
  ];
  const settled=await Promise.allSettled(jobs);
  const failedSources=["imdb-coming-soon-movie","imdb-coming-soon-tv","imdb-popular-movies","imdb-popular-tv","anilist"]
    .filter((_,i)=>settled[i].status!=="fulfilled");
  const all=[]; const seen=new Set();
  for(const r of settled){ if(r.status!=="fulfilled") continue;
    for(const it of r.value||[]){ if(!it?.title) continue;
      const k=(it.imdbId||it.title.toLowerCase()+"|"+(it.year||""));
      if(seen.has(k)) continue; seen.add(k); all.push(it); } }
  if(!all.length) throw new Error("تعذّر جلب المستجدات الآن — ستظهر القائمة المحفوظة");
  const recent=all.filter(x=>x.releaseDate&&x.releaseDate>=recentFrom&&x.releaseDate<=todayIso&&(x.votes==null||x.votes>=100))
    .sort((a,b)=>b.releaseDate.localeCompare(a.releaseDate)||(b.votes||0)-(a.votes||0)).slice(0,24);
  all.forEach(x=>{ if(x.stage==="released"&&x.releaseDate&&x.releaseDate>todayIso) x.stage="finished"; });
  const upcoming=all.filter(x=>x.releaseDate&&x.releaseDate>todayIso&&x.releaseDate<=horizon)
    .sort((a,b)=>(a.anticipation||999)-(b.anticipation||999)||a.releaseDate.localeCompare(b.releaseDate)).slice(0,48);
  const undated=all.filter(x=>!x.releaseDate&&x.year&&x.year>=today.getFullYear()
    &&x.stage!=="released"&&(x.year>today.getFullYear()||["finished","filming","post","pre"].includes(x.stage)))
    .sort((a,b)=>(a.anticipation||999)-(b.anticipation||999)).slice(0,12);
  /* v115: coming-soon posters were gradient placeholders (The Real
     Finding Nemo / Ringleader: IMDb primaryImage is null, TVMaze
     image null, no Wikipedia page). Fill missing posters from
     TVMaze / Wikipedia exact pageimage / iTunes / official trailer
     thumbnail (key art) — verified exact title, never wrong art. */
  await fillReleasePosters([...recent,...upcoming,...undated]);
  const body={ok:true,source:"imdb-coming-soon+charts+anilist",updatedAt:new Date().toISOString(),
    recent,upcoming:[...upcoming,...undated],
    ...completeness(failedSources,recent.length+upcoming.length+undated.length>0)};
  releasesCache={at:Date.now(),body,ttl:body.complete?6*3600*1000:5*60*1000};
  return body;
}

/* ===== v166 /trending (Ahmad 14:48): «عايزين trending… غش من
   IMDb وLetterboxd وRotten Tomatoes… ابهرني». Structure inspired
   by IMDb Most Popular / Letterboxd Popular This Week / RT
   Trending, data only from verifiable sources we can honestly
   fetch without secret keys: IMDb most-popular charts (real rank
   order) + AniList TRENDING_DESC. No invented ranks, no LB/RT
   numbers claimed. 1h isolate cache; client keeps previous ranks
   for honest ▲▼ movement since its last update. */
/* v195: AniList CDN hotlinks answer 403 «Your request was blocked»
   (verified live 2026-12-24) — anime covers load through here.
   Strict allowlist (AniList cover CDN only, no open proxy/SSRF),
   official cover bytes unchanged, long immutable cache. */
/* Poster hosts whose art the client must pixel-measure for baked
   padding: hosts without CORS (Letterboxd/iTunes/TVMaze/IMDb CDN)
   canvas-taint, so content bounds were silently unknown and padded
   art sealed as frame-true. Strict host+path allowlist, every
   redirect hop revalidated, image magic checked below. */
export function posterImgHostOk(host, u) {
  const h = String(host || "").toLowerCase(), path = u?.pathname || "";
  if (h === "s4.anilist.co") return /^\/file\/anilistcdn\/media\/(anime|character|staff)\/cover\//.test(path);
  if (h === "image.tmdb.org" || h === "media.themoviedb.org") return /^\/t\/p\//.test(path);
  if (h === "m.media-amazon.com" || h === "images-na.ssl-images-amazon.com" || h === "ia.media-imdb.com")
    return /^\/images\//.test(path);
  if (h === "a.ltrbxd.com") return /^\/resized\//.test(path);
  if (/^is\d-ssl\.mzstatic\.com$/.test(h)) return /^\/image\/thumb\//.test(path);
  if (h === "static.tvmaze.com") return /^\/uploads\/images\//.test(path);
  if (h === "upload.wikimedia.org") return /^\/wikipedia\//.test(path);
  if (h === "tampatheatre.org") return path === "/wp-content/uploads/2026/12/Artificial_Poster.png";
  return false;
}
async function posterImgLookup(request, url) {
  const u = url.searchParams.get("u") || "";
  let t; try { t = new URL(u); } catch { return json(request, { ok: false, error: "رابط غير صالح" }, 400); }
  if (t.protocol !== "https:" || t.username || t.password
      || (t.port && t.port !== "443") || !posterImgHostOk(t.hostname, t))
    return json(request, { ok: false, error: "مصدر غير مسموح" }, 400);
  /* One upstream shot used to 502 the whole cover (CDN hotlink guard /
     transient 403-5xx / extraLarge missing while large exists), and
     new-anime cards whose only art is AniList stayed blank. Retry:
     referer + no-referer, extraLarge -> large -> medium. */
  const sizes = [...new Set([t.href,
    t.href.replace(/\/cover\/(?:extraLarge|medium)\//, "/cover/large/"),
    t.href.replace(/\/cover\/(?:extraLarge|large)\//, "/cover/medium/")])];
  for (const href of sizes) {
    for (const referer of ["https://anilist.co/", null]) {
      try {
        const headers = {
          "User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36",
          Accept: "image/avif,image/webp,image/png,image/jpeg,*/*" };
        if (referer) headers.Referer = referer;
        const res = await fetchValidated(href, headers, posterImgHostOk, 10000);
        const ct = (res.headers.get("content-type") || "").split(";")[0].trim().toLowerCase();
        if (res.ok && (/^image\/(jpeg|png|webp|avif|gif)$/.test(ct) || ct === "application/octet-stream")) {
          if (Number(res.headers.get("content-length")) > 10_000_000) continue;
          const buf = await res.arrayBuffer();
          if (buf.byteLength > 10_000_000 || buf.byteLength < 100) continue;
          const b = new Uint8Array(buf.slice(0, 12));
          const magic = (b[0]===0xff&&b[1]===0xd8) ? "image/jpeg"
            : (b[0]===0x89&&b[1]===0x50) ? "image/png"
            : (String.fromCharCode(...b.slice(0,4))==="RIFF") ? "image/webp" : null;
          if (!magic && ct === "application/octet-stream") continue;
          return new Response(buf, { status: 200, headers: {
            "Content-Type": magic || ct,
            "Cache-Control": "public, max-age=2592000, immutable",
            ...corsHeaders(request) } });
        }
        if (res.status === 404) break; /* this size does not exist: next size */
      } catch { /* network/timeout: next variant */ }
    }
  }
  return json(request, { ok: false, error: "تعذّر جلب الملصق" }, 502);
}
let trendingCache=null;
async function trendingLookup(force=false){
  if(!force&&trendingCache&&Date.now()-trendingCache.at<(trendingCache.ttl||3600*1000)) return trendingCache.body;
  const chart=(type,chartType,venue)=>graphql(
    `{ chartTitles(first:40, chart:{chartType:${chartType}}){ edges{ node{ ${REL_FIELDS} } } } }`,{},"US",10000)
    .then(d=>(d?.chartTitles?.edges||[]).map((e,i)=>mapReleaseTitle(e.node,{rank:i+1,chart:type,venue})).filter(Boolean));
  const jobs=[
    chart("movie","MOST_POPULAR_MOVIES"),
    chart("series","MOST_POPULAR_TV_SHOWS"),
    (async()=>{ const data=await anilistGql(`query{Page(page:1,perPage:30){media(type:ANIME,status_in:[RELEASING,FINISHED,NOT_YET_RELEASED],sort:TRENDING_DESC){id title{english romaji} seasonYear format status startDate{year month day} coverImage{extraLarge large medium} genres averageScore popularity trending description(asHtml:false)}}}`);
      return (data?.Page?.media||[]).map((m,i)=>({imdbId:null,
        title:m.title?.english||m.title?.romaji,
        originalTitle:m.title?.romaji&&m.title.romaji!==m.title?.english?m.title.romaji:null,
        englishTitle:m.title?.english||null,akaTitles:m.title?.romaji&&m.title.romaji!==m.title?.english?[m.title.romaji]:[],
        ext:m.id?{anilist:m.id}:null,
        year:m.seasonYear||null,type:"anime",format:m.format||null,
        releaseDate:(m.startDate?.year&&m.startDate?.month&&m.startDate?.day)
          ?`${m.startDate.year}-${String(m.startDate.month).padStart(2,"0")}-${String(m.startDate.day).padStart(2,"0")}`:null,
        poster:(()=>{ const c=m.coverImage?.extraLarge||m.coverImage?.large||m.coverImage?.medium||null; return c&&!/\/default\.(?:jpg|png)/i.test(c)?c:null; })(),
        genres:m.genres||[],imdbRating:null,votes:null,anilistPopularity:m.popularity??null,
        stage:m.status==="NOT_YET_RELEASED"?"pre":(m.status==="RELEASING"||m.status==="FINISHED")?"released":null,
        rank:i+1,chart:"anime",anilistScore:m.averageScore||null,
        plot:String(m.description||"").replace(/<[^>]+>/g,"").trim()||null})).filter(x=>x.title);
    })(),
  ];
  const settled=await Promise.allSettled(jobs);
  const failedSources=["imdb-movies","imdb-series","anilist"].filter((_,i)=>settled[i].status!=="fulfilled"||!(settled[i].value||[]).length);
  const [movies,series,anime]=settled.map(r=>r.status==="fulfilled"?(r.value||[]):[]);
  if(!movies.length&&!series.length&&!anime.length)
    throw new Error("تعذّر جلب الأكثر رواجًا الآن — ستظهر القائمة المحفوظة");
  await fillReleasePosters([...movies,...series].slice(0,40));
  const body={ok:true,source:"imdb-most-popular+anilist-trending",
    updatedAt:new Date().toISOString(),movies,series,anime,
    ...completeness(failedSources,movies.length+series.length+anime.length>0)};
  trendingCache={at:Date.now(),body,ttl:body.complete?3600*1000:5*60*1000};
  return body;
}


/* ===== v170 /boxoffice + /onthisday (Ahmad 16:56 «نفذ الباقي»,
   no A-vs-B): box-office race + on-this-day anniversaries, from
   the Facebook-pages ideas (Frames of Story / Anime Press) built
   honestly from verifiable sources only.
   /boxoffice: IMDb boxOfficeWeekendChart (verified live
   2026-12-23: weekend 2026-12-18..20, Avengers: Doomsday
   $365,317,242 weekend) + rankedLifetimeGrosses per title
   (XWW worldwide / XNDOM international / XDOM domestic) +
   productionBudget when IMDb lists one. Weekend gross is the
   domestic (US/Canada) chart figure — labelled as such, never
   dressed up as worldwide. 1h isolate cache.
   /onthisday: Wikidata publication-date (P577) month/day match
   for films with an IMDb id, fame-ordered by sitelinks, enriched
   from IMDb titles(ids) (poster/rating/genres). The date is the
   recorded first-publication/premiere date; the country of that
   first release can differ — the client says so. 12h cache per
   month/day; Wikidata is slow (~8s), so it is never on a hot path. */
export function parseTitleBoxOffice(t){
  const grosses={};
  const areaOf=n=>{ const code=String(n.boxOfficeAreaType?.code||"").toUpperCase();
    const text=String(n.boxOfficeAreaType?.text||"").toLowerCase();
    if(code==="XWW"||/worldwide|global/.test(text)) return "XWW";
    if(code==="XNDOM"||/international|outside|non-domestic/.test(text)) return "XNDOM";
    if(code==="XDOM"||/domestic|north america|united states|canada/.test(text)) return "XDOM";
    return code||null; };
  for(const n of (t?.rankedLifetimeGrosses?.edges||[]).map(x=>x?.node).filter(Boolean)){
    const code=areaOf(n);
    if(!code||n.total?.amount==null) continue;
    const prev=grosses[code];
    if(!prev||n.total.amount>prev.amount)
      grosses[code]={amount:n.total.amount,currency:n.total.currency||null,
        rank:prev?.rank!=null&&n.rank!=null?Math.min(prev.rank,n.rank):(n.rank??prev?.rank??null)};
  }
  const ww=grosses.XWW?.amount??null;
  const budget=t?.productionBudget?.budget?.amount??null;
  if(ww==null&&budget==null&&grosses.XDOM?.amount==null&&grosses.XNDOM?.amount==null) return null;
  /* 2026-12-27 (Ahmad, Ramayana): the currency was queried and then
     dropped, so a ¥800m budget rendered as «800 مليون دولار». The
     currency travels with every amount; a dollar milestone is only
     claimed for a dollar gross. */
  const wwCur=grosses.XWW?.currency||null;
  return { worldwideGross:ww, worldwideCurrency:wwCur, worldwideRank:grosses.XWW?.rank??null,
    domesticGross:grosses.XDOM?.amount??null, domesticCurrency:grosses.XDOM?.currency||null,
    internationalGross:grosses.XNDOM?.amount??null, internationalCurrency:grosses.XNDOM?.currency||null,
    budget, budgetCurrency:t?.productionBudget?.budget?.currency||null,
    milestone:wwCur==="USD"?(ww>=2e9?2000:ww>=1e9?1000:ww>=750e6?750:ww>=500e6?500:ww>=250e6?250:ww>=100e6?100:null):null };
}
export function parseBoxOfficeChart(chart){
  const entries=(chart?.entries||[]).map((e,i)=>{
    const t=e?.title; if(!t?.id||!t.titleText?.text) return null;
    const facts=parseTitleBoxOffice(t)||{};
    return { imdbId:t.id, ...titleEvidenceOf(t),
      year:t.releaseYear?.year??null, type:"movie", rank:i+1,
      poster:t.primaryImage?.url||null,
      genres:(t.titleGenres?.genres||[]).map(g=>g?.genre?.text).filter(Boolean),
      ...originOf(t),
      imdbRating:t.ratingsSummary?.aggregateRating??null,
      votes:t.ratingsSummary?.voteCount??null,
      weekendGross:e.weekendGross?.total?.amount??null,
      weekendCurrency:e.weekendGross?.total?.currency||null,
      weekendScope:"domestic-us-canada",
      worldwideGross:facts.worldwideGross??null, worldwideCurrency:facts.worldwideCurrency??null, worldwideRank:facts.worldwideRank??null,
      domesticGross:facts.domesticGross??null, domesticCurrency:facts.domesticCurrency??null,
      internationalGross:facts.internationalGross??null, internationalCurrency:facts.internationalCurrency??null,
      budget:facts.budget??null, budgetCurrency:facts.budgetCurrency??null,
      milestone:facts.milestone??null };
  }).filter(Boolean);
  return { weekendStart:chart?.weekendStartDate||null,
    weekendEnd:chart?.weekendEndDate||null, items:entries,
    scope:{weekend:"domestic-us-canada",lifetime:["worldwide","domestic","international"]} };
}
let boxOfficeCache=null;
async function boxOfficeLookup(force=false){
  if(!force&&boxOfficeCache&&Date.now()-boxOfficeCache.at<(boxOfficeCache.ttl||3600*1000)) return boxOfficeCache.body;
  const data=await graphql(
    `{ boxOfficeWeekendChart(limit:10){ weekendStartDate weekendEndDate entries{
      weekendGross{total{amount currency}}
      title{ id titleText{text} originalTitleText{text} akas(first:30){edges{node{text country{id} language{id}}}} releaseYear{year}
        primaryImage{url} ratingsSummary{aggregateRating voteCount}
        titleGenres{genres{genre{text}}}
        countriesOfOrigin{countries{id text}} spokenLanguages{spokenLanguages{id text}}
        productionBudget{budget{amount currency}}
        rankedLifetimeGrosses(first:5){edges{node{boxOfficeAreaType{code text} rank total{amount currency}}}} } } } }`,
    {},"US",15000);
  const parsed=parseBoxOfficeChart(data?.boxOfficeWeekendChart);
  if(!parsed.items.length) throw new Error("تعذّر جلب شباك التذاكر الآن — ستظهر القائمة المحفوظة");
  const body={ok:true,source:"imdb-box-office-weekend",updatedAt:new Date().toISOString(),...parsed,
    complete:true,partial:false,failedSources:[]};
  boxOfficeCache={at:Date.now(),body,ttl:3600*1000};
  return body;
}
export function parseOnThisDay(bindings,enriched,month,day,currentYear){
  const seen=new Set(), out=[];
  for(const b of bindings||[]){
    const imdb=b?.imdb?.value, date=String(b?.date?.value||"").slice(0,10);
    if(!/^tt\d+$/.test(imdb||"")||seen.has(imdb)) continue;
    const m=date.match(/^(\d{4})-(\d{2})-(\d{2})$/); if(!m) continue;
    if(Number(m[2])!==month||Number(m[3])!==day) continue;
    const year=Number(m[1]), yearsAgo=currentYear-year;
    if(yearsAgo<1) continue;
    const t=enriched?.get(imdb); if(!t?.title) continue;
    seen.add(imdb);
    out.push({...t,releaseDate:date,yearsAgo,
      sitelinks:Number(b?.sitelinks?.value)||0,
      milestone:yearsAgo%25===0?yearsAgo:yearsAgo%10===0?yearsAgo:yearsAgo%5===0?yearsAgo:null});
  }
  return out.sort((a,b)=>b.sitelinks-a.sitelinks);
}
const onThisDayCache=new Map();
async function onThisDayLookup(month,day,force=false,localDate=null){
  const now=new Date();
  const ld=String(localDate||"").match(/^(\d{4})-(\d{2})-(\d{2})$/);
  const localYear=ld?Number(ld[1]):now.getUTCFullYear();
  const mm=month>=1&&month<=12?month:ld?Number(ld[2]):now.getUTCMonth()+1;
  const dd=day>=1&&day<=31?day:ld?Number(ld[3]):now.getUTCDate();
  const key=localYear+"-"+mm+"-"+dd, hit=onThisDayCache.get(key);
  if(!force&&hit&&Date.now()-hit.at<12*3600*1000) return hit.body;
  const year=localYear;
  /* films AND TV series (Q5398426) — anniversaries are not
     film-only; 2026-12-26 Ahmad: section still empty at 06:34.
     SPARQL (25s) + enrichment (15s) could exceed the client's 30s
     timeout, so the client aborted and the loading notice stayed.
     Budgets now 18s + 10s, inside the client window. */
  const sparql=`SELECT ?film ?date ?imdb ?sitelinks WHERE {
    VALUES ?kind { wd:Q11424 wd:Q5398426 }
    ?film wdt:P31 ?kind; wdt:P577 ?date; wdt:P345 ?imdb; wikibase:sitelinks ?sitelinks.
    FILTER(MONTH(?date)=${mm} && DAY(?date)=${dd} && YEAR(?date)<${year} && ?sitelinks>=12)
  } ORDER BY DESC(?sitelinks) LIMIT 36`;
  const res=await fetchTimeout("https://query.wikidata.org/sparql?format=json&query="+encodeURIComponent(sparql),
    {headers:{"User-Agent":"MMZ/1.0 (movie app; on-this-day anniversaries)",Accept:"application/sparql-results+json"}},18000);
  if(!res.ok) throw new Error("تعذّر جلب ذكريات اليوم الآن — ستظهر القائمة المحفوظة");
  const bindings=(await res.json().catch(()=>null))?.results?.bindings||[];
  const ids=[...new Set(bindings.map(b=>b?.imdb?.value).filter(x=>/^tt\d+$/.test(x||"")))].slice(0,36);
  if(!ids.length) throw new Error("لا ذكريات موثقة لهذا اليوم بعد");
  const data=await graphql(
    `query($ids:[ID!]!){ titles(ids:$ids){ ${REL_FIELDS} } }`,{ids},"US",10000);
  const enriched=new Map();
  for(const t of data?.titles||[]){ const m=mapReleaseTitle(t); if(m) enriched.set(t.id,m); }
  const items=parseOnThisDay(bindings,enriched,mm,dd,year);
  if(!items.length) throw new Error("لا ذكريات موثقة لهذا اليوم بعد");
  const body={ok:true,source:"wikidata-publication-date+imdb",updatedAt:new Date().toISOString(),
    month:mm,day:dd,localDate:ld?localDate:null,total:items.length,returned:items.length,
    truncated:false,complete:true,partial:false,failedSources:[],items};
  boundedSet(onThisDayCache,key,{at:Date.now(),body},40);
  return body;
}

/* v65/v82 ratings-lookup: IMDb /10 + RT tomatometer % + LB /5 for one title.
   Exact normalized title + year match only; unknown stays null (honest —). */
const normT=s=>String(s||"").toLowerCase().normalize("NFKD").replace(/[\u0300-\u036f]/g,"").replace(/[^a-z0-9]+/g," ").trim();
/* v108: normT erases Arabic script entirely, so an Arabic title
   normalized to "" and could never match (or matched everything).
   normU keeps Unicode letters for original-title comparison. */
const normU=s=>String(s||"").toLowerCase().normalize("NFKD").replace(/[\u0300-\u036f\u064b-\u0652]/g,"").replace(/[^\p{L}\p{N}]+/gu," ").trim();
const kindOk=(kind,want)=>!want||kind===want||(want==="anime"&&(kind==="series"||kind==="movie"));
const slugify=s=>normT(String(s||"").replace(/['\u2019]/g,"")).replace(/ /g,"-"); /* v71: Paris, je t'aime -> paris-je-taime not paris-je-t-aime */
async function fetchDebug(url,headers={}){
  try{const res=await fetchValidated(url,{"User-Agent":UA,Accept:"text/html,application/json",...headers},
    h=>/(^|\.)rottentomatoes\.com$/.test(h),8000);
    const text=await res.text();
    return {status:res.status,len:text.length,rows:(text.match(/search-page-media-row/g)||[]).length,
      challenge:/just a moment|attention required|captcha|are you a robot/i.test(text.slice(0,4000)),
      snippet:text.replace(/\s+/g," ").slice(0,240),text};}
  catch(e){return {status:0,len:0,rows:0,error:String(e?.message||e),text:""};}
}
export function parseRtPageIdentity(html){
  const h=String(html||"");
  let found=null;
  for(const m of h.matchAll(/<script[^>]*type=["']application\/ld\+json["'][^>]*>([\s\S]*?)<\/script>/gi)){
    try{ const data=JSON.parse(m[1].trim());
      const walk=v=>{ if(!v||typeof v!=="object"||found) return;
        if(Array.isArray(v)){ v.forEach(walk); return; }
        const types=[].concat(v["@type"]||[]).join(" ");
        if(/\b(Movie|TVSeries|TVSeason)\b/.test(types)&&v.name){
          const rawName=decodeEntities(String(v.name));
          const nameYear=Number(rawName.match(/\((\d{4})\)\s*$/)?.[1])||null;
          const altTitles=[].concat(v.alternateName||[]).map(x=>decodeEntities(String(x)).trim()).filter(Boolean);
          const director=[].concat(v.director||[]).map(x=>decodeEntities(String(x?.name||x||"")).trim()).filter(Boolean)[0]||null;
          found={title:rawName.replace(/\s*\(\d{4}\)\s*$/,"").replace(/:\s*Season\s+\d+\s*$/i,"").trim(),
            altTitles,director,
            year:Number(String(v.datePublished||v.releaseDate||v.startDate||v.dateCreated||"").slice(0,4))||nameYear,
            kind:/TV/.test(types)?"series":"movie"}; return; }
        Object.values(v).forEach(walk); };
      walk(data);
    }catch{}
    if(found) break;
  }
  if(found?.title&&found.year) return found;
  const metaTitle=key=>decodeEntities(
    h.match(new RegExp(`(?:property|name)=["']${key}["'][^>]*content=["']([^"']+)["']`,"i"))?.[1]
    ||h.match(new RegExp(`content=["']([^"']+)["'][^>]*(?:property|name)=["']${key}["']`,"i"))?.[1]||"")
    .replace(/\s*\|\s*Rotten Tomatoes\s*$/i,"").replace(/:\s*Season\s+\d+\s*$/i,"")
    .replace(/\s*\(\d{4}\)\s*$/,"").trim();
  const og=metaTitle("og:title"), twitter=metaTitle("twitter:title");
  const titleTag=decodeEntities(h.match(/<title>([^<]+)<\/title>/i)?.[1]||"")
    .replace(/\s*\|\s*Rotten Tomatoes\s*$/i,"").replace(/:\s*Season\s+\d+\s*$/i,"")
    .replace(/\s*\(\d{4}\)\s*$/,"").trim();
  const visible=decodeEntities(h.replace(/<script[\s\S]*?<\/script>/gi," ")
    .replace(/<style[\s\S]*?<\/style>/gi," ").replace(/<[^>]+>/g," "))
    .replace(/\s+/g," ");
  /* v376 The Innocent: RT series pages may carry the year only as
     visible "Release Date, Apr 30, 2021" / "Season 1 ... Apr 2021",
     with no JSON date and no year in <title>. The old parser then
     rejected the proven tv/the_innocent page (100%) as unidentified.
     Read the labelled release/start date only — never a related
     title's year elsewhere on the page. */
  const labelledYear=visible.match(/\b(?:Release Date|Air Date|Premiere Date|Original Release Date|Starts)\b[^0-9]{0,90}?(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)?\s*\d{0,2}(?:st|nd|rd|th)?,?\s*((?:19|20)\d{2})\b/i)?.[1]
    ||visible.match(/\bSeason\s*1\b[^0-9]{0,60}?((?:19|20)\d{2})\b/i)?.[1];
  const yr=Number(h.match(/"(?:releaseDate|datePublished|startDate|dateCreated)"\s*:\s*"((?:19|20)\d{2})/)?.[1]
    ||h.match(/<title>[^<]*\(((?:19|20)\d{2})\)/)?.[1]||(og+" "+titleTag).match(/\(((?:19|20)\d{2})\)/)?.[1]
    ||h.match(/\b(?:release|start)-?year=["']((?:19|20)\d{2})["']/i)?.[1]
    ||labelledYear||0)||null;
  const director=found?.director
    ||visible.match(/\bDirector\s+([A-Z][\p{L}.'’-]+(?:\s+[A-Z][\p{L}.'’-]+){1,3})\s+(?:Screenwriter|Writer|Network|Rating|Genre)\b/u)?.[1]||null;
  return {title:found?.title||og||twitter||titleTag||null,
    altTitles:found?.altTitles||[],director,year:found?.year||yr,kind:found?.kind||null};
}
export function rtIdentityOk(page,title,year,type,alt=null,identity={}){
  const names=[page?.title,...(page?.altTitles||[])].filter(Boolean).map(normU);
  const wanted=[title,alt].filter(Boolean).map(normU);
  if(!names.length||!wanted.some(x=>names.includes(x))) return false;
  if(year&&(!page.year||Math.abs(page.year-year)>1)) return false;
  /* v381: a proven unreleased identity can never borrow a past
     same-name RT page (What Happens at Night 1941). A future page
     year, or no page year on an exact-title page, may prove it. */
  if(isUnreleasedStage(identity?.stage)&&page.year
      &&page.year<new Date().getFullYear()) return false;
  const want=/^(tv|series|episode)$/i.test(type||"")?"series":type==="anime"?null:type;
  if(want&&page.kind&&page.kind!==want) return false;
  return true;
}
export function rtAbsentProven(page,parsed,identity={}){
  if(parsed?.rt!=null) return false;
  if(parsed?.absentProven) return true;
  /* Resolved identity-proven page + proven unreleased stage + no
     score percent anywhere = not rated yet. A score percent the
     parser missed stays a failure, never absence. */
  return isUnreleasedStage(identity?.stage)
    &&!/"scorePercent"\s*:\s*"?\d/.test(String(page||""));
}
export function parseRtScorePage(page,audienceFallback=null){
  const h=String(page||"");
  /* v376: score objects can nest (season/audience breakdowns), so
     \{[^}]*\} stopped before scorePercent and a proven 100% page
     parsed as failure. Extract each balanced object and judge all
     of them; absence needs explicit zero counts everywhere. */
  const objects=key=>{
    const out=[],re=new RegExp(`"${key}"\\s*:\\s*\\{`,"g"); let m;
    while((m=re.exec(h))){
      let i=re.lastIndex-1,depth=0,inStr=false,esc=false;
      for(;i<h.length;i++){
        const c=h[i];
        if(inStr){ if(esc)esc=false; else if(c==="\\")esc=true; else if(c==='"')inStr=false; continue; }
        if(c==='"')inStr=true;
        else if(c==="{")depth++;
        else if(c==="}"&&--depth===0){ out.push(h.slice(re.lastIndex-1,i+1)); break; }
      }
    }
    return out;
  };
  const field=(obj,name)=>obj.match(new RegExp(`"${name}"\\s*:\\s*"?([0-9]+(?:\\.[0-9]+)?)%?"?`))?.[1];
  const critics=objects("criticsScore").map(o=>({
    score:Number(field(o,"scorePercent"))||null,
    liked:Number(field(o,"likedCount"))||0,
    notLiked:Number(field(o,"notLikedCount"))||0,
    votes:Number(field(o,"reviewCount"))||null}));
  const scoredCritics=critics.find(x=>x.score!=null)
    ||critics.find(x=>x.liked+x.notLiked>0);
  if(scoredCritics?.score!=null)
    return {rt:scoredCritics.score,rtKind:"critics",rtVotes:scoredCritics.votes};
  if(scoredCritics)
    return {rt:Math.round(100*scoredCritics.liked/(scoredCritics.liked+scoredCritics.notLiked)),
      rtKind:"critics",rtVotes:scoredCritics.votes};
  const audience=objects("audienceScore").map(o=>({
    score:Number(field(o,"scorePercent"))||null,
    votes:Number(field(o,"ratingCount"))||null}));
  const scoredAudience=audience.find(x=>x.score!=null);
  if(scoredAudience)
    return {rt:scoredAudience.score,rtKind:"audience",rtVotes:scoredAudience.votes};
  if(audienceFallback!=null)return {rt:+audienceFallback,rtKind:"audience",rtVotes:null};
  return {rt:null,rtKind:null,rtVotes:null,
    absentProven:critics.length>0&&audience.length>0
      &&critics.every(x=>x.score==null&&x.liked+x.notLiked===0&&!x.votes)
      &&audience.every(x=>x.score==null&&!x.votes)
      &&!/"scorePercent"\s*:\s*"\d+%"/.test(h)};
}
async function rtFetchPage(path,headers){
  const key="https://www.rottentomatoes.com/"+path;
  const hit=_sourcePageCache.get(key);
  if(hit&&Date.now()-hit.at<10*60e3) return hit.text;
  if(_sourcePageInflight.has(key)) return _sourcePageInflight.get(key);
  const job=(async()=>{
    const res=await fetchValidated(key,headers,
      h=>/(^|\.)rottentomatoes\.com$/.test(h),8000);
    if(!res.ok) throw new Error("RT HTTP "+res.status);
    const text=await res.text();
    if(/just a moment|attention required|captcha|are you a robot/i.test(text.slice(0,4000)))
      throw new Error("RT challenge");
    boundedSet(_sourcePageCache,key,{at:Date.now(),text},300);
    return text;
  })().finally(()=>_sourcePageInflight.delete(key));
  _sourcePageInflight.set(key,job); return job;
}
const RT_BROWSER_HDR={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36","Accept-Language":"en-US,en;q=0.9",Accept:"text/html,application/xhtml+xml"};
async function rtLookupKnown(ext,title,year,type,alt=null,identity={}){
  const path=String(ext||"").replace(/^\/+|\/+$/g,"");
  if(!/^(m|tv)\/[a-z0-9_-]+$/i.test(path)) return null;
  try{
    const page=await rtFetchPage(path,RT_BROWSER_HDR);
    const pageIdentity=parseRtPageIdentity(page);
    if(!rtIdentityOk(pageIdentity,title,year,type,alt,identity)) return null;
    const parsed=parseRtScorePage(page);
    return {...parsed,absentProven:rtAbsentProven(page,parsed,identity),
      ext:{rottentomatoes:path}};
  }catch{ return null; }
}
async function rtLookup(title,year,type,debug,direct,alt=null,identity={}){
 /* v66 debug: RT search rows differ by section — movies use
    tomatometer-score/release-year, TV uses tomatometerscore/startyear
    (no hyphens), and title-page criticsScore starts with averageRating
    before likedCount. v65 regexes matched movies only, so every series
    (Agency, Breaking Bad) returned rt:null live on Vercel while local
    movie tests passed. Parse media rows + both spellings. */
 const BROWSER_HDR={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36","Accept-Language":"en-US,en;q=0.9",Accept:"text/html,application/xhtml+xml"};
 /* Direct mode (enrichment): skip the search page entirely and
    prove identity on the title page itself via priority slugs. */
 if(!direct) try{
  const dbg=await fetchDebug("https://www.rottentomatoes.com/search?search="+encodeURIComponent(title),BROWSER_HDR);
  if(debug)debug.rtSearch={status:dbg.status,len:dbg.len,rows:dbg.rows,challenge:dbg.challenge,error:dbg.error||null};
  const html=dbg.text;
  /* A challenged/empty search page proves nothing: fall through to
     the identity-proving direct slug instead of sealing failure. */
  if(html&&!dbg.challenge){
  const re=/<search-page-media-row\b([^>]*)>([\s\S]*?)<\/search-page-media-row>/gi;let m;
  const rows=[];
  while((m=re.exec(html))){
   const attrs=m[1],blk=m[2];
   const href=blk.match(/href="https:\/\/www\.rottentomatoes\.com\/(m|tv)\/([a-z0-9_-]+)"/i); /* v108: hyphen slugs (the-secret-of-kells, RT 90%) never matched [a-z0-9_]+ -> rt:null */
   const score=(attrs+" "+blk).match(/tomatometer-?score="(\d+)"/i);
   const name=decodeEntities(blk.match(/<a[^>]+slot="title"[^>]*>([\s\S]*?)<\/a>/i)?.[1]||blk.match(/<img[^>]+alt="([^"]+)"/i)?.[1]||"");
   const yr=(attrs.match(/(?:start|release)-?year="(\d{4})"/i)?.[1])||blk.match(/slot="year"[^>]*>\s*(\d{4})/i)?.[1];
   if(!href||!name)continue;
   const kind=href[1]==="tv"?"series":"movie";
   const want=/^(tv|series|episode)$/i.test(type||"")?"series":type; /* client sends type=tv — v65 compared to "series" so every series was filtered out, rt:null on Vercel AND local */
   if(want&&kind!==want&&!(want==="anime"&&kind==="series"))continue;
   /* Full title only: a colon prefix is not identity, and a
      missing year proves nothing when the year is known. */
   if(normU(name)!==normU(title))continue;
   if(year&&(!yr||Math.abs(+yr-year)>1))continue;
   if(isUnreleasedStage(identity?.stage)&&yr&&+yr<new Date().getFullYear())continue;
   rows.push({href,score,aud:(attrs+" "+blk).match(/audience-?score="(\d+)"/i),yr:yr?+yr:null});
  }
  const distinctRows=[...new Map(rows.map(r=>[r.href[1]+"/"+r.href[2],r])).values()];
  const exactRows=year?distinctRows.filter(r=>r.yr===year):distinctRows;
  let pool=exactRows.length?exactRows:distinctRows;
  /* Ambiguous search rows (Chef 2014 among same-name rows) must not
     end the lookup: fall through to the direct-slug page, whose own
     identity (title+year+type) proves or rejects it. */
  if(pool.length>1) pool=[];
  for(const row of pool){
   const {href,score,aud}=row;
   let rt=score?+score[1]:null,rtKind=rt!=null?"critics":null,rtVotes=null;
   /* ROOT FIX (2026-12-24): search rows carry the score but never the
      rater count, and the title page was fetched only when the score
      was missing — so rtVotes was null for every scored title (Fjord
      91% with reviewCount 182 on its page, null in the API). Always
      read the title page: critics reviewCount / audience ratingCount. */
   let absentProven=false;
   {try{const page=await rtFetchPage(href[1]+"/"+href[2],BROWSER_HDR);
    if(!rtIdentityOk(parseRtPageIdentity(page),title,year,type,alt,identity)) continue; /* unproven search row: direct slug still gets its chance */
    const parsed=parseRtScorePage(page,aud?+aud[1]:null);
    if(parsed.rt!=null){rt=parsed.rt;rtKind=parsed.rtKind;rtVotes=parsed.rtVotes;}
    absentProven=rtAbsentProven(page,parsed,identity);
   }catch{ if(rt==null&&aud){rt=+aud[1];rtKind="audience";} }}
   return {rt,rtKind,rtVotes,absentProven,ext:{rottentomatoes:href[1]+"/"+href[2]}};
  }
  }
 }catch{}
 /* v108 direct-slug fallback: search rows can miss/rename a title
    whose RT page exists (The Secret of Kells 90%). Try the exact
    title slug (underscores, hyphens, +/- year); accept only when
    the page itself names the title and a critics score exists. */
 try{
  const BROWSER_HDR2={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36","Accept-Language":"en-US,en;q=0.9",Accept:"text/html,application/xhtml+xml"};
  const bases=[...new Set([title,alt].filter(Boolean).map(slugify).filter(Boolean))];
  const kind=/^(tv|series|episode)$/i.test(type||"")?"tv":"m";
  /* Year slugs first; the bare slug (Dune = 1984) is accepted only
     when the page itself proves title + year + type. */
  /* v369 Loveless: festival year 2017, RT slug loveless_2018
     (US release). Year±1 slugs join; page identity still proves. */
  const slugs=direct
   ?[...new Set([year?bases[0].replace(/-/g,"_")+"_"+year:null,
      bases[0].replace(/-/g,"_"),
      bases[1]?bases[1].replace(/-/g,"_"):(year?bases[0].replace(/-/g,"_")+"_"+(year+1):bases[0])]
      .filter(Boolean))].slice(0,3) /* v376: alt identity without breaking the 3-page direct budget */
   :[...new Set(bases.flatMap(base=>[year?base.replace(/-/g,"_")+"_"+year:null,year?base+"-"+year:null,
      year?base.replace(/-/g,"_")+"_"+(year+1):null,
      year?base.replace(/-/g,"_")+"_"+(year-1):null,
      base.replace(/-/g,"_"),base]).filter(Boolean))];
  for(const slug of slugs){
   const page=await rtFetchPage(kind+"/"+slug,BROWSER_HDR2).catch(()=>null);
   if(!page)continue;
   if(!rtIdentityOk(parseRtPageIdentity(page),title,year,type,alt,identity))continue;
   const parsed=parseRtScorePage(page);
   return {...parsed,absentProven:rtAbsentProven(page,parsed,identity),
     ext:{rottentomatoes:kind+"/"+slug}}; /* identity proven; rt:null = truly no score */
  }
 }catch{}
 return {rt:null};
}
function lbSlugCandidates(title,year){
 const base=slugify(title),shortRaw=title.split(":")[0].trim();
 const short=shortRaw.length>=4?slugify(shortRaw):base; /* v117: "M" alone matched wrong film m-2023 */
 const bases=[...new Set([base,short,base.replace(/^the-/,""),short.replace(/^the-/,"")])];
 /* v123: very new same-name films get a numeric suffix on Letterboxd
    (Bad Day 2026 = bad-day-2026-1, 2.41/5 verified live) — try -1/-2
    after the year slug; page name+year still verified by callers. */
 return [...new Set(bases.flatMap(b=>[year?b+"-"+year:null,year?b+"-"+year+"-1":null,year?b+"-"+year+"-2":null,year?b+"-"+(year-1):null,year?b+"-"+(year+1):null,b,b+"-1"]).filter(Boolean))];
}
/* 2026-12-27 (Ahmad, Ramayana detail: DVD-cover art 0.80 then the
   2025 re-release art, both leaving large navy bars in the equal
   2/3 frame): Letterboxd is a trusted screen-poster authority
   (Ahmad's standing rule) and serves its film poster at exact
   2/3 (600x900 / 1000x1500). It joins the poster chain as the
   frame-true rescue when every earlier candidate leaves visible
   bars. Identity is strict: page name = full title and page year
   within ±1 (a missing page year proves nothing); the empty
   placeholder is never a poster. */
export function parseLetterboxdPage(html){
 const h=String(html||"");
 const meta=key=>decodeEntities(
   h.match(new RegExp(`(?:property|name)=["']${key}["'][^>]*content=["']([^"']+)["']`,"i"))?.[1]
   ||h.match(new RegExp(`content=["']([^"']+)["'][^>]*(?:property|name)=["']${key}["']`,"i"))?.[1]||"").trim();
 const og=meta("og:title"), twitter=meta("twitter:title");
 const titleTag=decodeEntities(h.match(/<title>([^<]+)<\/title>/i)?.[1]||"")
   .replace(/\s*[•·-]\s*Letterboxd\s*$/i,"").trim();
 const rawName=og||twitter||titleTag;
 const nameYear=rawName.match(/\(((?:19|20)\d{2})\)\s*(?:directed by.*)?$/i)?.[1];
 const pageName=rawName.replace(/\s*\(((?:19|20)\d{2})\)\s*(?:directed by.*)?$/i,"")
   .replace(/\s+directed by\s+.+$/i,"").trim();
 const yr=Number(nameYear
   ||h.match(/"(?:datePublished|releaseDate|startDate)"\s*:\s*"((?:19|20)\d{2})/)?.[1]
   ||h.match(/\bdata-film-(?:release-)?year=["']((?:19|20)\d{2})["']/i)?.[1]||0)||null;
 const m=h.match(/https:\/\/a\.ltrbxd\.com\/resized\/film-poster\/[^"'\s]+\.jpg(?:\?v=[a-z0-9]+)?/i);
 const poster=m&&!/empty-poster/i.test(m[0])
   ?m[0].replace(/-0-\d+-0-\d+-crop\.jpg/i,"-0-1000-0-1500-crop.jpg"):null;
 const imdbId=h.match(/imdb\.com\/title\/(tt\d+)/i)?.[1]||null;
 const director=decodeEntities(
   h.match(/"director"\s*:\s*(?:\[\s*)?\{\s*"@type"\s*:\s*"Person"\s*,\s*"name"\s*:\s*"([^"]+)"/)?.[1]
   ||h.match(/"director"\s*:\s*"([^"]+)"/)?.[1]
   ||rawName.match(/\bdirected by\s+([^•·|]+)$/i)?.[1]
   ||h.match(/directed by ([^<"]+?)(?: •|"|<)/i)?.[1]||"").trim()||null;
 const runtime=Number(h.match(/"duration":"PT(?:(\d+)H)?(?:(\d+)M)?"/)
   ?((+h.match(/"duration":"PT(?:(\d+)H)?(?:(\d+)M)?"/)[1]||0)*60+(+h.match(/"duration":"PT(?:(\d+)H)?(?:(\d+)M)?"/)[2]||0))
   :(h.match(/\b(\d{1,3})\s*mins?\b/i)?.[1]||0))||null;
 /* v376: aggregateRating may nest / reorder fields; read the
    balanced object, then plain fields. A parse miss stays failure. */
 const aggStart=h.search(/"aggregateRating"\s*:\s*\{/);
 let agg="";
 if(aggStart>=0){
   let i=h.indexOf("{",aggStart),depth=0,inStr=false,esc=false;
   for(let j=i;j<h.length;j++){ const c=h[j];
     if(inStr){ if(esc)esc=false; else if(c==="\\")esc=true; else if(c==='"')inStr=false; continue; }
     if(c==='"')inStr=true; else if(c==="{")depth++;
     else if(c==="}"&&--depth===0){ agg=h.slice(i,j+1); break; } }
 }
 const rating=Number(agg.match(/"ratingValue"\s*:\s*"?([0-9.]+)"?/)?.[1]
   ||h.match(/"ratingValue"\s*:\s*"?([0-9.]+)"?/)?.[1]||0)||null;
 const ratingCountMatch=agg.match(/"ratingCount"\s*:\s*"?([0-9]+)"?/)
   ||h.match(/"ratingCount"\s*:\s*"?([0-9]+)"?/);
 const ratingCount=ratingCountMatch?Number(ratingCountMatch[1]):null;
 const altTitles=new Set();
 for(const x of h.matchAll(/"alternateName"\s*:\s*(?:"([^"]+)"|\[([^\]]+)\])/g)){
   if(x[1]) altTitles.add(decodeEntities(x[1]).trim());
   else for(const y of String(x[2]||"").matchAll(/"([^"]+)"/g))
     altTitles.add(decodeEntities(y[1]).trim());
 }
 const altBlock=h.match(/Alternative Titles[\s\S]{0,3000}?(?:<\/p>|<\/div>|<h[23]\b)/i)?.[0]||"";
 if(altBlock){
   const text=decodeEntities(altBlock.replace(/<[^>]+>/g," "))
     .replace(/Alternative Titles/i,"").trim();
   for(const part of text.split(/\s*,\s*/)){
     const clean=part.trim();
     if(clean&&clean.length<=120) altTitles.add(clean);
   }
 }
 return {name:pageName||null,altTitles:[...altTitles].filter(Boolean),
   year:yr,poster,imdbId,director,runtime,rating,
   ratingCount:ratingCount||null,
   hasRatingValue:/"ratingValue"/.test(h),
   absentProven:rating==null&&ratingCount===0&&!/"ratingValue"/.test(h)};
}
export function parseLetterboxdPoster(html,title,year){
 const pg=parseLetterboxdPage(html);
 if(!pg.name||normU(pg.name)!==normU(title)) return null;
 if(year&&(!pg.year||Math.abs(pg.year-year)>1)) return null;
 return pg.poster;
}
/* 2026-12-27 ROOT (Ahmad: Bad Day Netflix poster swapped to the
   cartoon «BAD DAY!»; Violent Night 2 vanished): title+year is NOT
   identity — two distinct works share both (Bad Day 2026 Netflix
   feature = slug bad-day-2026-1, BAD DAY! 2026 Blair Smith short
   = bad-day-2026). normU strips punctuation, so the FIRST slug
   candidate matched and won. Every candidate page is now judged
   together: a known IMDb id / director / runtime decides; else a
   punctuation-exact page name beats punctuation-different ones;
   else exact-year beats ±1; still ambiguous = NO Letterboxd art
   or rating (honest barred original / «—» beats a wrong work). */
export function pickLetterboxdMatch(matches,title,year,identity={}){
 const wanted=[title,identity?.alt,identity?.originalTitle,
   ...(identity?.akaTitles||[])].filter(Boolean).map(normU);
 const named=(matches||[]).filter(x=>x&&x.name
   &&[x.name,...(x.altTitles||[])].some(n=>wanted.includes(normU(n))));
 if(!named.length) return null;
 const id=String(identity?.imdbId||identity?.id||"");
 let pool;
 if(/^tt\d+$/.test(id)){
   /* v381 exact IMDb ID wins caller year: a wrong 1941 caller year
      must not filter out the upcoming page that proves tt27549797. */
   const byId=named.filter(x=>x.imdbId===id);
   if(byId.length) pool=byId;
   else if(named.some(x=>x.imdbId)) return null; /* pages prove other works */
   else pool=named.filter(x=>!year||(x.year&&Math.abs(x.year-year)<=1));
 }else{
   pool=named.filter(x=>!year||(x.year&&Math.abs(x.year-year)<=1));
   if(isUnreleasedStage(identity?.stage))
     pool=pool.filter(x=>!x.year||x.year>=new Date().getFullYear());
 }
 if(!pool.length) return null;
 if(pool.length>1&&identity?.director){
   const byDir=pool.filter(x=>x.director&&normU(x.director)===normU(identity.director));
   if(byDir.length) pool=byDir;
 }
 if(pool.length>1&&Number(identity?.runtime)>0){
   const rt=Number(identity.runtime);
   const byRt=pool.filter(x=>x.runtime&&Math.abs(x.runtime-rt)<=Math.max(10,rt*0.15));
   if(byRt.length) pool=byRt;
 }
 if(pool.length>1){
   const exact=pool.filter(x=>[x.name,...(x.altTitles||[])]
     .some(n=>n.toLowerCase()===String(title).trim().toLowerCase()));
   if(exact.length) pool=exact;
 }
 if(pool.length>1&&year){
   const exactYear=pool.filter(x=>x.year===year);
   if(exactYear.length) pool=exactYear;
 }
 const distinct=[...new Map(pool.map(x=>[x.slug,x])).values()];
 return distinct.length===1?distinct[0]:null;
}
const LB_BROWSER_HDR={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36","Accept-Language":"en-US,en;q=0.9",Accept:"text/html,application/xhtml+xml"};
async function letterboxdPages(title,year,fullOnly,alt=null,identity={}){
 const base=slugify(title);
 /* Direct mode (enrichment): priority slugs only — year, the
    same-name suffixes that decide Bad Day, and the bare slug.
    Identity is still judged together by pickLetterboxdMatch;
    a miss heals on the full ratings/poster path. */
 if(fullOnly==="direct"){
  const altBase=alt?slugify(alt):null;
  const hasId=/^tt\d+$/.test(String(identity?.imdbId||identity?.id||""));
  const slugs=[...new Set(hasId&&!year
    ?[base+"-1",base,altBase?altBase+"-1":null]
    :hasId
      ?[year?base+"-"+year:null,year?base+"-"+year+"-1":null,base+"-1"]
      :[year?base+"-"+year:null,year?base+"-"+year+"-1":null,
        altBase&&year?altBase+"-"+year:base].filter(Boolean))].filter(Boolean).slice(0,3); /* 3 pages max: subrequest budget below */
  const outcomes={attempted:slugs.length,notFound:0,failed:0,pages:0};
  const pages=await mapLimit(slugs,4,async slug=>{
   try{ const html=await fetchText("https://letterboxd.com/film/"+slug+"/",LB_BROWSER_HDR);
     outcomes.pages++; return {slug,...parseLetterboxdPage(html)};
   }catch(e){ if(/HTTP 404\b/.test(String(e?.message||e))) outcomes.notFound++;
     else outcomes.failed++; return null; } });
  const out=pages.filter(Boolean); out.lbFetch=outcomes; return out;
 }
 const altBase=alt?slugify(alt):null;
 const bases=fullOnly?[...new Set([base,base.replace(/^the-/,""),altBase].filter(Boolean))]
   :[...new Set([base,(title.split(":")[0].trim().length>=4?slugify(title.split(":")[0].trim()):base),
      base.replace(/^the-/,""),slugify(title.split(":")[0].trim()).replace(/^the-/,""),
      altBase,altBase?altBase.replace(/^the-/,""):null].filter(Boolean))];
 const slugs=[...new Set(bases.flatMap(b=>[year?b+"-"+year:null,year?b+"-"+year+"-1":null,
   year?b+"-"+year+"-2":null,year?b+"-"+(year-1):null,year?b+"-"+(year+1):null,b,b+"-1"]).filter(Boolean))];
  const tried=slugs.slice(0,28);
  const outcomes={attempted:tried.length,notFound:0,failed:0,pages:0};
  const pages=await mapLimit(tried,6,async slug=>{
   try{ const html=await fetchText("https://letterboxd.com/film/"+slug+"/",LB_BROWSER_HDR);
     outcomes.pages++; return {slug,...parseLetterboxdPage(html)};
   }catch(e){ if(/HTTP 404\b/.test(String(e?.message||e))) outcomes.notFound++;
     else outcomes.failed++; return null; } });
 const out=pages.filter(Boolean); out.lbFetch=outcomes; return out;
}
async function letterboxdPoster(title,year,identity){
 const pages=await letterboxdPages(title,year,true,identity?.alt||null,identity);
 const pick=pickLetterboxdMatch(pages.filter(x=>x.poster),title,year,identity);
 /* settled distinguishes "searched, no proven poster" from a
    network failure: blur proof needs every source settled. */
 return pick?{ok:true,source:"letterboxd-poster",title,year:year||null,settled:true,
   poster:pick.poster,ext:{letterboxd:pick.slug}}
  :{ok:true,source:"letterboxd-poster",title,year:year||null,poster:null,settled:pages.length>0,ext:{}};
}
async function lbLookupKnown(slug,title,year,identity={},alt=null){
  const clean=String(slug||"").replace(/^\/+|\/+$/g,"");
  if(!/^[a-z0-9-]+$/i.test(clean)) return null;
  try{
    const html=await fetchText("https://letterboxd.com/film/"+clean+"/",LB_BROWSER_HDR);
    const page={slug:clean,...parseLetterboxdPage(html)};
    const pick=pickLetterboxdMatch([page],title,year,{...identity,alt:alt||identity?.alt});
    if(!pick) return null;
    return {lb:pick.rating!=null?Math.round(pick.rating*10)/10:null,
      lbVotes:pick.ratingCount||null,
      absentProven:!!pick.absentProven
        ||(isUnreleasedStage(identity?.stage)&&pick.rating==null&&!pick.hasRatingValue),
      ext:{letterboxd:pick.slug}};
  }catch{ return null; }
}
/* v380 (Ahmad 2027-01-01 Harry Potter 2026 series: LB «تعذّر
   الجلب» forever): Letterboxd officially does not support
   returning TV shows — only a small selection of limited/
   miniseries and TV movies. A returning series (IMDb titleType
   tvSeries, never tvMiniSeries) whose full candidate hunt
   completed cleanly — every slug either 404 or a fetched page
   that identity-rejected as another work, zero blocked/network
   failures — is PROVEN absent («غير مقيّم بعد»), not a fetch
   failure. Direct/batch hunts (3 slugs) never prove absence;
   a present exception page (Big Little Lies, Black Mirror)
   still wins because the pick runs first. */
export function letterboxdAbsentProven({type,titleType,fetchOutcome,direct}={}){
  const f=fetchOutcome||{};
  return !direct&&titleType==="tvSeries"
    &&/^(tv|series|episode|anime)$/i.test(type||"")
    &&f.attempted>=3&&f.failed===0
    &&f.notFound+f.pages===f.attempted;
}
async function lbLookup(title,year,identity,direct){
 /* Same ambiguity guard as the poster rescue: a same-name same-year
    work must never lend its rating. Short-title pages (subtitle
    dropped) still count, judged by the same pick. Direct mode
    (feed enrichment under budget) checks full-title pages only —
    half the fan-out; the full ratings path still heals misses. */
 const pages=await letterboxdPages(title,year,direct?"direct":false,identity?.alt||null,identity);
 const pick=pickLetterboxdMatch(pages,title,year,identity);
 if(pick) return {lb:pick.rating!=null?Math.round(pick.rating*10)/10:null,
   lbVotes:pick.ratingCount||null,
   absentProven:!!pick.absentProven
     ||(isUnreleasedStage(identity?.stage)&&pick.rating==null&&!pick.hasRatingValue),
   ext:{letterboxd:pick.slug}};
 let titleType=identity?.titleType||null;
 if(!direct&&!titleType&&/^tt\d+$/.test(String(identity?.imdbId||""))
     &&/^(tv|series|episode|anime)$/i.test(identity?.type||"")){
   const bridge=await imdbLookup(title,year,identity.type,null,identity.imdbId).catch(()=>null);
   titleType=bridge?.titleType||null; }
 const absentProven=letterboxdAbsentProven({type:identity?.type,titleType,
   fetchOutcome:pages.lbFetch,direct});
 return {lb:null,absentProven,
   ...(absentProven?{absentReason:"letterboxd-returning-tv-unsupported"}:{})};
}
/* v82: IMDb rating too — GraphQL mainSearch (verified live 22 Dec 2026:
   Avengers: Doomsday 6.7, Dune: Part Three 7.8, Ink 6.9; unreleased
   King aggregateRating null = honest —). Exact normalized title +
   year±1 + type only, never a same-name different title. */
/* v358: IMDb AKAs ranked for ratings identity chase. A series whose
   RT page is indexed by its SEASON title (Harry Potter -> Harry
   Potter and the Philosopher's Stone) puts that name first; English
   AKAs next, then Latin-script, shortest first. Identity is still
   proven on the target page (exact name/year/type) before any
   value is accepted, so a same-name work can never leak in. */
export function rankedAkaTitles(akas,title){
 const base=normU(title), seen=new Set(), out=[];
 for(const a of akas||[]){
  const text=String(a?.text||a||"").trim(); if(!text) continue;
  const k=normU(text); if(!k||k===base||seen.has(k)) continue; seen.add(k);
  const latin=/^[\x00-\x7F]+$/.test(text);
  /* Possessive/full form ending in the base title (Tim Burton's
     Corpse Bride) is the RT/LB name — rank it with season titles. */
  const score=latin&&(k.startsWith(base+" ")||k.endsWith(" "+base))?0:a?.language?.id==="en"?1:latin?2:3;
  out.push({text,score}); }
 return out.sort((x,y)=>x.score-y.score||x.text.length-y.text.length)
  .slice(0,8).map(x=>x.text);
}
async function imdbLookup(title,year,type,debug,id){
 try{
  /* v170: client library already knows the IMDb id for imported
     titles — use it directly; title search alone missed foreign
     titles whose IMDb titleText is the English AKA. */
  if(/^tt\d+$/.test(String(id||""))){
   const d=await graphql("query($id:ID!){title(id:$id){id titleText{text} originalTitleText{text} releaseYear{year} releaseDate{day month year} productionStatus{currentProductionStage{text}} titleType{id} ratingsSummary{aggregateRating voteCount} akas(first:30){edges{node{text country{id} language{id}}}}}}",{id});
   const t=d?.title;
   if(t){ const akas=(t.akas?.edges||[]).map(x=>x?.node).filter(Boolean);
     const en=akas.find(a=>a.language?.id==="en"&&/^(US|GB|XWW)$/.test(a.country?.id||""))||akas.find(a=>a.language?.id==="en");
     const rating=t.ratingsSummary?.aggregateRating??null;
     return {imdb:rating!=null?Math.round(rating*10)/10:null,imdbVotes:t.ratingsSummary?.voteCount??null,
       year:identityPayloadYear(t),releaseDate:identityReleaseDate(t),stage:stageOf(t),
       alt:en&&normU(en.text)!==normU(title)?en.text:(t.titleText?.text&&normU(t.titleText.text)!==normU(title)?t.titleText.text:null),
       orig:t.originalTitleText?.text&&normU(t.originalTitleText.text)!==normU(title)?t.originalTitleText.text:null,
       absentProven:rating==null,titleType:t.titleType?.id||null,akaTitles:rankedAkaTitles(akas,title),ext:{imdb:t.id}}; }
  }
  /* 2026-12-26 (All of a Sudden 2026, IMDb 7.8 verified live):
     first:8 was filled with same-name works from 1919-2019 and the
     2026 film never entered the candidate set, so the tile showed
     «—» while RT/LB had values. Wider window + a title+year retry
     (which surfaces the exact work first) before honest null. */
  const searchImdb=async term=>{
   const data=await graphql(
    "query($s:String!){mainSearch(first:25,options:{searchTerm:$s,type:TITLE}){edges{node{entity{... on Title{id titleText{text} originalTitleText{text} releaseYear{year} releaseDate{day month year} productionStatus{currentProductionStage{text}} titleType{id} ratingsSummary{aggregateRating voteCount} akas(first:30){edges{node{text country{id} language{id}}}}}}}}}}",
    {s:term},"US",10000);
   return (data?.mainSearch?.edges||[]).map(e=>e?.node?.entity).filter(Boolean); };
  const want=/^(tv|series|episode)$/i.test(type||"")?"series":type;
  let edges=await searchImdb(title);
  const exactYear=e=>{ const y=e.releaseYear?.year;
    return [e.titleText?.text,e.originalTitleText?.text].filter(Boolean)
      .some(n=>normU(n)===normU(title))&&(!year||!y||Math.abs(y-year)<=1); };
  if(year&&!edges.some(exactYear)){
    const more=await searchImdb(title+" "+year).catch(()=>[]);
    const seenIds=new Set(edges.map(e=>e.id));
    edges=[...more.filter(e=>!seenIds.has(e.id)),...edges];
  }
  if(debug)debug.imdbCandidates=edges.map(e=>({t:e.titleText?.text,y:e.releaseYear?.year,k:e.titleType?.id,r:e.ratingsSummary?.aggregateRating??null}));
  const candPool=[...new Map(edges.filter(e=>{
   const names=[e.titleText?.text,e.originalTitleText?.text,...(e.akas?.edges||[]).map(x=>x?.node?.text)].filter(Boolean);
   if(!names.some(n=>normU(n)===normU(title)))return false;
   const y=e.releaseYear?.year;
   if(year&&(!y||Math.abs(y-year)>1))return false;
   const kind=normalizeTitleType(e.titleType?.id);
   if(kind!=="movie"&&kind!=="series")return false;
   return kindOk(kind,want);
  }).map(e=>[e.id,e])).values()];
  const exactPool=year?candPool.filter(e=>e.releaseYear?.year===year):candPool;
  const pool=exactPool.length?exactPool:candPool;
  if(pool.length>1) return {imdb:null,ambiguous:true};
  for(const e of pool){
   const rating=e.ratingsSummary?.aggregateRating??null;
   /* v117: English AKA from IMDb itself — RT/LB rate foreign titles
      under it (M. Son of the Century). Verified same title entity. */
   const akas=(e.akas?.edges||[]).map(x=>x?.node).filter(Boolean);
   const en=akas.find(a=>a.language?.id==="en"&&/^(US|GB|XWW)$/.test(a.country?.id||""))
     ||akas.find(a=>a.language?.id==="en");
   const alt=en&&normU(en.text)!==normU(title)?en.text:null;
   const orig=e.originalTitleText?.text;
   return {imdb:rating!=null?Math.round(rating*10)/10:null,imdbVotes:e.ratingsSummary?.voteCount??null,year:identityPayloadYear(e),releaseDate:identityReleaseDate(e),stage:stageOf(e),alt,orig:orig&&normU(orig)!==normU(title)?orig:null,absentProven:rating==null&&!!e.id,titleType:e.titleType?.id||null,akaTitles:rankedAkaTitles(akas,title),ext:e.id?{imdb:e.id}:{}};
  }
 }catch(err){ if(debug)debug.imdbError=String(err?.message||err); }
 return {imdb:null};
}
async function altTitle(title,year,type){
 /* v91: foreign titles are rated under their English name
    (Les chansons d'amour -> Love Songs: RT 61%, LB 3.6, both null
    under the French title). Wikipedia search, accepted only when
    the snippet names the original title and the year matches. */
 try{
  const q=encodeURIComponent(title+" "+(year||"")+" "+(/^(tv|series|episode)$/i.test(type||"")?"tv series":"film"));
  const res=await fetchTimeout("https://en.wikipedia.org/w/api.php?action=query&list=search&srsearch="+q+"&srlimit=5&format=json",
   {headers:{"User-Agent":"MMZ/1.0 (movie app; availability lookup)"}});
  if(!res.ok) return null;
  const hits=(await res.json())?.query?.search||[];
  for(const h of hits){
   const snip=String(h.snippet||"").replace(/<[^>]+>/g," ").replace(/&#0?39;|&apos;/g,"'");
   if(!normT(snip).includes(normT(title))) continue;
   /* v117: altTitle returned people/lists live (Lorenzo Zurzolo,
      List of Breaking Bad episodes) — require a film/series page. */
   if(/^list of\b/i.test(h.title||"")) continue;
   if(!/\b(film|movie|television series|tv series|miniseries|limited series|anime)\b/i.test(snip+" "+(h.title||""))) continue;
   if(/\b(born|actor|actress|director|producer|screenwriter)\b/i.test(snip)&&!/\b(film|series)\b/i.test(h.title||"")) continue;
   const y=+(String(h.title+" "+snip).match(/\b(19|20)\d{2}\b/)?.[0]||0)||null;
   if(year&&y&&Math.abs(y-year)>1) continue;
   const base=String(h.title||"").replace(/\s*\([^)]*\)\s*$/,"").trim();
   if(base&&normT(base)!==normT(title)) return base;
  }
 }catch{}
 return null;
}
/* v356 ratings lanes (Ahmad approved attention priority): ratings
   and poster decision are separate invocations/lanes. Each source
   has its own batch so IMDb/RT/LB paint as each arrives, and only
   the missing source is retried. Budget is measured from the worst
   direct hunt, not hoped: RT/LB try at most 3 identity-proving
   pages per unknown work; IMDb unknown search is at most 2 calls.
   Counting a Cache API match+put per work as subrequests too, an
   8-work unknown RT/LB batch is <=24 upstream + <=16 cache ops =
   40/50, leaving reserve. A proven slug/ID is one page/entity, so
   12 works is <=12 + <=24 = 36/50. Larger would be unsafe on the
   free plan; the client loops the next attention batch at once. */
export const RATINGS_BATCH_BUDGET={subrequestLimit:50,reserve:8,
  rtWorstPerUnknown:3,lbWorstPerUnknown:3,imdbWorstPerUnknown:2,
  worstPerKnown:1,cacheOpsPerWork:2,unknownBatch:8,knownBatch:12};
export function parseRatingsNeed(raw){
  if(raw&&typeof raw==="object"&&!Array.isArray(raw))
    return {imdb:raw.imdb!==false,rt:raw.rt!==false,lb:raw.lb!==false};
  const parts=String(raw||"").split(",").map(x=>x.trim().toLowerCase()).filter(Boolean);
  if(!parts.length) return {imdb:true,rt:true,lb:true};
  return {imdb:parts.includes("imdb"),rt:parts.includes("rt")||parts.includes("rottentomatoes"),
    lb:parts.includes("lb")||parts.includes("letterboxd")};
}
export function ratingsBatchLimit(source,items){
  const known=(items||[]).every(x=>source==="imdb"
    ?/^tt\d+$/.test(String(x?.imdbId||x?.ext?.imdb||""))
    :!!(source==="rt"?x?.ext?.rottentomatoes:x?.ext?.letterboxd));
  return known?RATINGS_BATCH_BUDGET.knownBatch:RATINGS_BATCH_BUDGET.unknownBatch;
}
const ratingValueOf=(source,r)=>source==="imdb"?r?.imdb:source==="rt"?r?.rt:r?.lb;
const ratingExtOf=(source,r)=>source==="imdb"?r?.ext?.imdb:source==="rt"?r?.ext?.rottentomatoes:r?.ext?.letterboxd;
export function ratingSourceState(source,r){
  if(ratingValueOf(source,r)!=null) return "present";
  /* ext is attached only after the source page/entity itself proved
     identity, so ext + null is a proven absent score. No ext means
     ambiguity/failure/no proven page: honest unknown, retryable. */
  /* v357: identity alone does not prove a missing score
     (A Bug's Life LB parse miss). Explicit proof only. */
  return r?.absentProven?"absent":"failed";
}
const _ratingSourceCache=new Map(), _ratingSourceInflight=new Map();
export function ratingSourceCacheKey(source,item){
  const id=/^tt\d+$/.test(String(item?.imdbId||item?.ext?.imdb||""))
    ?(item.imdbId||item.ext.imdb):null;
  return source+"|"+(id?"id:"+id:normU(item?.title||"")+"|"+(item?.year||"")+"|"+(item?.type||"movie"));
}
function ratingCacheCompatible(cached,item){
  if(!cached) return false;
  const id=/^tt\d+$/.test(String(item?.imdbId||item?.ext?.imdb||""))
    ?(item.imdbId||item.ext.imdb):null;
  if(id&&cached.imdbId&&cached.imdbId!==id) return false;
  if(item?.year&&cached.year&&Math.abs(Number(item.year)-Number(cached.year))>1) return false;
  /* v381 poisoned wrong-year cache: proven unreleased identity
     never reuses a past-year failure/absent/value from another
     same-name work, even under the exact IMDb cache key. */
  if(isUnreleasedStage(item?.stage)&&cached.year
      &&Number(cached.year)<new Date().getFullYear()
      &&cached.stage!==item.stage) return false;
  if(cached.stage&&item?.stage&&cached.stage!==item.stage
      &&(isUnreleasedStage(cached.stage)||isUnreleasedStage(item.stage))) return false;
  const names=[item?.title,item?.alt].filter(Boolean).map(normU);
  const cachedNames=[cached.title,cached.alt].filter(Boolean).map(normU);
  return !!id&&cached.imdbId===id||names.some(n=>cachedNames.includes(n));
}
function ratingCacheFreshMs(state){
  return state==="present"?6*3600e3:state==="absent"?30*60e3:0; /* v361 failed is never fresh: visible retry must reach upstream, inflight coalescing bounds duplicates */
}
function ratingCacheStaleMs(state){
  return state==="present"?24*3600e3:state==="absent"?2*3600e3:0;
}
async function readRatingSourceEdge(key,item,origin){
  try{
    if(!origin||typeof caches==="undefined"||!caches.default) return null;
    const url=origin+"/__mmz_ratings_source/v381/"+encodeURIComponent(key);
    const hit=await caches.default.match(new Request(url,{method:"GET"})).catch(()=>null);
    if(!hit) return null;
    const data=await hit.json().catch(()=>null);
    return ratingCacheCompatible(data,item)?data:null;
  }catch{ return null; }
}
async function writeRatingSourceEdge(key,data,origin){
  try{
    if(!origin||typeof caches==="undefined"||!caches.default||data.state==="failed") return;
    const url=origin+"/__mmz_ratings_source/v381/"+encodeURIComponent(key);
    const maxAge=Math.max(60,Math.round(ratingCacheStaleMs(data.state)/1000));
    await caches.default.put(new Request(url,{method:"GET"}),
      new Response(JSON.stringify(data),{headers:{
        "Content-Type":"application/json; charset=utf-8",
        "Cache-Control":`public, max-age=${maxAge}, stale-while-revalidate=${maxAge}`}}));
  }catch{}
}
async function getCachedRatingSource(source,item,fetchFn,opts={}){
  const key=ratingSourceCacheKey(source,item);
  const now=Date.now();
  let cached=_ratingSourceCache.get(key)||null;
  if(cached&&!ratingCacheCompatible(cached,item)) cached=null;
  if(!cached&&opts.edge!==false&&!opts.bypassCache){
    cached=await readRatingSourceEdge(key,item,opts.origin);
    if(cached) boundedSet(_ratingSourceCache,key,cached,2000);
  }
  const age=cached?now-(cached.checkedAt||0):Infinity;
  const refresh=async()=>{
    if(_ratingSourceInflight.has(key)) return _ratingSourceInflight.get(key);
    const job=(async()=>{
      const raw=await fetchFn().catch(()=>null)||{};
      const state=ratingSourceState(source,raw);
      const data={...raw,source,state,title:item.title,
        year:raw.year??item.year??null,stage:raw.stage??item.stage??null,
        releaseDate:raw.releaseDate??item.releaseDate??null,
        type:item.type||"movie",alt:item.alt||null,
        imdbId:/^tt\d+$/.test(String(item.imdbId||item.ext?.imdb||raw.ext?.imdb||""))
          ?(item.imdbId||item.ext?.imdb||raw.ext.imdb):null,
        checkedAt:Date.now(),cache:"miss",stale:false};
      boundedSet(_ratingSourceCache,key,data,2000);
      if(opts.edge!==false) await writeRatingSourceEdge(key,data,opts.origin);
      return data;
    })().finally(()=>_ratingSourceInflight.delete(key));
    _ratingSourceInflight.set(key,job);
    return job;
  };
  if(cached&&!opts.bypassCache&&age<ratingCacheFreshMs(cached.state))
    return {...cached,cache:"hit",stale:false};
  if(cached&&!opts.bypassCache&&age<ratingCacheStaleMs(cached.state)
      &&(opts.allowStale||cached.state==="present")){
    /* Stale-while-revalidate: paint the proven value now, renew the
       shared identity/value behind it. A failed renewal never
       replaces the stale proven answer in this response. */
    if(opts.ctx?.waitUntil) opts.ctx.waitUntil(refresh().catch(()=>null));
    return {...cached,cache:"stale",stale:true};
  }
  return refresh();
}
function ratingSourceFetch(source,item,{direct=false,debug=null,knownOnly=false}={}){
  if(source==="rt") return async()=>{
    const known=item.ext?.rottentomatoes
      ?await rtLookupKnown(item.ext.rottentomatoes,item.title,item.year,item.type,item.alt,item):null;
    if(known||knownOnly) return known||{rt:null};
    return rtLookup(item.title,item.year,item.type,debug,direct,item.alt||null,item);
  };
  if(source==="lb") return async()=>{
    const known=item.ext?.letterboxd
      ?await lbLookupKnown(item.ext.letterboxd,item.title,item.year,{imdbId:item.imdbId,alt:item.alt||null,stage:item.stage||null},item.alt):null;
    if(known||knownOnly) return known||{lb:null};
    return lbLookup(item.title,item.year,{imdbId:item.imdbId,alt:item.alt||null,
      stage:item.stage||null,type:item.type,titleType:item.titleType||null},direct);
  };
  return ()=>imdbLookup(item.title,item.year,item.type,debug,item.imdbId);
}
export function parseRatingsBatchItems(param){
  return String(param||"").split(";").filter(Boolean).slice(0,24).map(s=>{
    const [title,year,type,imdbId,alt,ext]=s.split("~").map(v=>{
      try{return decodeURIComponent(v||"");}catch{return v||"";} });
    if(!title) return null;
    return {title:title.slice(0,200),year:+year||null,type:type||"movie",
      imdbId:/^tt\d+$/.test(imdbId||"")?imdbId:null,
      alt:alt?alt.slice(0,200):null,
      ext:{imdb:/^tt\d+$/.test(imdbId||"")?imdbId:null,
        rottentomatoes:ext&&/^(m|tv)\/[a-z0-9_-]+$/i.test(ext)?ext:null,
        letterboxd:ext&&/^[a-z0-9-]+$/i.test(ext)?ext:null}};
  }).filter(Boolean);
}
async function imdbBatchKnown(items,opts){
  /* One GraphQL titles(ids) call for every uncached known IMDb ID;
     identity is the ID itself, never a title guess. */
  const out=new Map(), misses=[];
  for(const item of items){
    const key=ratingSourceCacheKey("imdb",item);
    let cached=_ratingSourceCache.get(key)||null;
    if(cached&&!ratingCacheCompatible(cached,item)) cached=null;
    if(!cached&&opts.edge!==false)
      cached=await readRatingSourceEdge(key,item,opts.origin);
    const age=cached?Date.now()-(cached.checkedAt||0):Infinity;
    if(cached&&age<ratingCacheStaleMs(cached.state)){
      boundedSet(_ratingSourceCache,key,cached,2000);
      out.set(item,{...cached,cache:age<ratingCacheFreshMs(cached.state)?"hit":"stale",
        stale:age>=ratingCacheFreshMs(cached.state)});
      if(age>=ratingCacheFreshMs(cached.state)&&opts.ctx?.waitUntil)
        opts.ctx.waitUntil(getCachedRatingSource("imdb",item,
          ratingSourceFetch("imdb",item,{direct:true}),
          {...opts,allowStale:false,bypassCache:true}).catch(()=>null));
    }else misses.push(item);
  }
  if(misses.length){
    let byId=new Map();
    try{
      const data=await graphql(
        "query($ids:[ID!]!){titles(ids:$ids){id titleText{text} originalTitleText{text} releaseYear{year} releaseDate{day month year} productionStatus{currentProductionStage{text}} titleType{id} ratingsSummary{aggregateRating voteCount} akas(first:30){edges{node{text country{id} language{id}}}}}}",
        {ids:misses.map(x=>x.imdbId)},"US",10000);
      byId=new Map((data?.titles||[]).filter(Boolean).map(t=>[t.id,t]));
    }catch{}
    for(const item of misses){
      const t=byId.get(item.imdbId);
      const raw=t?{imdb:t.ratingsSummary?.aggregateRating!=null
          ?Math.round(t.ratingsSummary.aggregateRating*10)/10:null,
        imdbVotes:t.ratingsSummary?.voteCount??null,
        absentProven:t.ratingsSummary?.aggregateRating==null,
        year:identityPayloadYear(t),releaseDate:identityReleaseDate(t),stage:stageOf(t),
        titleType:t.titleType?.id||null,ext:{imdb:t.id}}
        :{imdb:null};
      const state=ratingSourceState("imdb",raw);
      const data={...raw,source:"imdb",state,title:item.title,
        year:raw.year??item.year??null,stage:raw.stage??item.stage??null,
        releaseDate:raw.releaseDate??item.releaseDate??null,
        type:item.type||"movie",alt:item.alt||null,imdbId:item.imdbId,
        checkedAt:Date.now(),cache:"miss",stale:false};
      const key=ratingSourceCacheKey("imdb",item);
      boundedSet(_ratingSourceCache,key,data,2000);
      if(opts.edge!==false) await writeRatingSourceEdge(key,data,opts.origin);
      out.set(item,data);
    }
  }
  return out;
}
export async function ratingsBatch(source,param,opts={}){
  if(!["imdb","rt","lb"].includes(source))
    throw Object.assign(new Error("مصدر تقييم غير معروف"),{status:400});
  const all=parseRatingsBatchItems(param);
  const limit=ratingsBatchLimit(source,all);
  const items=all.slice(0,limit), deferred=all.length-items.length;
  let results;
  if(source!=="imdb"&&items.some(x=>x.imdbId)){
    /* Identity first in batch too: one IMDb titles(ids) bridge
       corrects year/stage before RT/LB spend their page budget. */
    const known=items.filter(x=>x.imdbId);
    const byItem=await imdbBatchKnown(known,opts).catch(()=>new Map());
    for(const item of known){
      const b=byItem.get(item); if(!b) continue;
      if(b.stage) item.stage=b.stage;
      if(b.releaseDate) item.releaseDate=b.releaseDate;
      if(b.titleType) item.titleType=b.titleType;
      if(b.year!=null) item.year=b.year;
      else if(isUnreleasedStage(b.stage)) item.year=null;
    }
  }
  if(source==="imdb"&&items.length&&items.every(x=>x.imdbId)){
    const byItem=await imdbBatchKnown(items,opts);
    results=items.map(x=>byItem.get(x));
  }else{
    results=await mapLimit(items,6,item=>getCachedRatingSource(source,item,
      ratingSourceFetch(source,item,{direct:true,
        knownOnly:!!(source==="rt"?item.ext?.rottentomatoes:item.ext?.letterboxd)}),
      {...opts,allowStale:true}));
  }
  const out=items.map((item,i)=>{
    const r=results[i]||{state:"failed"};
    return {title:item.title,year:r.year??item.year??null,stage:r.stage??item.stage??null,releaseDate:r.releaseDate??item.releaseDate??null,type:item.type,imdbId:item.imdbId||r.imdbId||null,
      source,state:r.state||ratingSourceState(source,r),
      imdb:r.imdb??null,imdbVotes:r.imdbVotes??null,
      rt:r.rt??null,rtKind:r.rtKind||null,rtVotes:r.rtVotes??null,
      lb:r.lb??null,lbVotes:r.lbVotes??null,
      absentProven:!!r.absentProven,absentReason:r.absentReason||null,
      ext:r.ext||null,checkedAt:r.checkedAt||null,
      cache:r.cache||"miss",stale:!!r.stale};
  });
  const failed=out.filter(x=>x.state==="failed").length;
  return {ok:true,source:"ratings-batch",ratingSource:source,items:out,
    returned:out.length,deferred,budget:RATINGS_BATCH_BUDGET,
    complete:!deferred&&out.every(x=>x.state==="present"),
    partial:!!deferred||out.some(x=>x.state!=="present"),
    failedSources:failed||deferred?[source]:[]};
}
async function ratingsLookup(title,year,type,debugFlag,altParam,id,opts={}){
 const debug=debugFlag?{}:null;
 /* Direct mode (feed enrichment): ONE parallel pass over only the
    sources still missing, no alternate-name chase. Full mode chases
    alternate names only for sources still missing after the direct
    pass; a source already present is never refetched. */
 const direct=!!opts.direct, need=parseRatingsNeed(opts.need);
 const item={title,year:year||null,stage:opts.stage||null,releaseDate:opts.releaseDate||null,
   type:type||"movie",titleType:opts.titleType||null,alt:altParam||null,
   imdbId:/^tt\d+$/.test(String(id||""))?id:null,
   ext:{imdb:/^tt\d+$/.test(String(id||""))?id:null,
     rottentomatoes:opts.ext?.rottentomatoes||null,
     letterboxd:opts.ext?.letterboxd||null}};
 const cacheOpts={ctx:opts.ctx,origin:opts.origin,edge:opts.edge,
   allowStale:direct,bypassCache:!!debug};
 /* v381 identity first: exact IMDb ID proves year/stage before
    RT/LB. A wrong caller year (1941) otherwise filtered the
    upcoming Letterboxd page and borrowed/failed RT identity. */
 let identityBridge=null;
 /* Budget guard (v381): when the caller already supplies a proven
    stage (feed enrichment identity), RT/LB guards use it directly
    and the parallel IMDb source still lands — no serial bridge
    fetch per card. Bridge only for uncertain identity. */
 if(item.imdbId&&!item.stage){
   identityBridge=await getCachedRatingSource("imdb",item,
     ratingSourceFetch("imdb",item,{direct:true,debug}),cacheOpts).catch(()=>null);
   if(!direct&&identityBridge&&!identityBridge.stage&&identityBridge.year===year)
     identityBridge=await getCachedRatingSource("imdb",item,
       ratingSourceFetch("imdb",item,{direct:true,debug}),
       {...cacheOpts,bypassCache:true}).catch(()=>identityBridge);
   if(identityBridge){
     if(identityBridge.stage) item.stage=identityBridge.stage;
     if(identityBridge.releaseDate) item.releaseDate=identityBridge.releaseDate;
     if(identityBridge.titleType) item.titleType=identityBridge.titleType;
     if(identityBridge.year!=null) item.year=identityBridge.year;
     else if(isUnreleasedStage(identityBridge.stage)) item.year=null;
   }
 }
 let [r,l,i]=await Promise.all([
  need.rt?getCachedRatingSource("rt",item,
    ratingSourceFetch("rt",item,{direct,debug}),cacheOpts):{rt:null},
  need.lb?getCachedRatingSource("lb",item,
    ratingSourceFetch("lb",item,{direct}),cacheOpts):{lb:null},
  need.imdb?(identityBridge||getCachedRatingSource("imdb",item,
    ratingSourceFetch("imdb",item,{direct,debug}),cacheOpts))
    :(identityBridge||{imdb:null,ext:id?{imdb:id}:{}})]);
 const finish=()=>{
  const got=[need.imdb?i.imdb:null,need.rt?r.rt:null,need.lb?l.lb:null].filter(v=>v!=null).length;
  const wanted=[need.imdb,need.rt,need.lb].filter(Boolean).length;
  const states={imdb:ratingSourceState("imdb",i),rt:ratingSourceState("rt",r),
    lb:ratingSourceState("lb",l)};
  return {ok:true,source:"ratings-lookup",title,year:item.year??null,stage:item.stage||null,releaseDate:item.releaseDate||null,titleType:item.titleType||i.titleType||null,
   imdb:i.imdb??null,imdbVotes:i.imdbVotes??null,
   rt:r.rt??null,rtKind:r.rtKind||null,rtVotes:r.rtVotes??null,
   lb:l.lb??null,lbVotes:l.lbVotes??null,
   ext:{...(r.ext||{}),...(l.ext||{}),...(i.ext||{})},states,
   complete:got===wanted,partial:got<wanted,
   absentProvenBySource:{imdb:!!i.absentProven,rt:!!r.absentProven,lb:!!l.absentProven},
   absentReasonBySource:{lb:l.absentReason||null},
   failedSources:["imdb","rt","lb"].filter(k=>need[k]&&states[k]==="failed"),
   ...(debug?{debug}:{})};
 };
 if(direct) return finish();
 /* v117: retry every missing value under EACH verified alternate
    name — client original title, IMDb English AKA, IMDb original,
    validated Wikipedia English title. «—» only after all fail. */
 const cands=[];
 const pushC=c=>{ if(c&&normU(c)!==normU(title)&&!cands.some(x=>normU(x)===normU(c)))cands.push(c); };
 pushC(altParam); pushC(i.alt); pushC(i.orig);
 for(const aka of i.akaTitles||[]) pushC(aka);
 /* Source-specific chase (need=rt only) never fetched IMDb, so the
    AKA bridge was missing exactly where the card lane needed it.
    One identity lookup supplies season-title/original names. */
 if(((need.rt&&r.rt==null)||(need.lb&&l.lb==null))&&!(i.akaTitles||[]).length){
   const bridge=await imdbLookup(title,year,type,debug,item.imdbId).catch(()=>null);
   if(bridge){ pushC(bridge.alt); pushC(bridge.orig);
     for(const aka of bridge.akaTitles||[]) pushC(aka);
     if(bridge.titleType) item.titleType=bridge.titleType;
     if(bridge.stage) item.stage=bridge.stage;
     if(bridge.releaseDate) item.releaseDate=bridge.releaseDate;
     if(bridge.year!=null) item.year=bridge.year;
     else if(isUnreleasedStage(bridge.stage)) item.year=null;
     if(bridge.ext?.imdb){ item.imdbId=bridge.ext.imdb;
       if(!i.ext?.imdb) i={...i,ext:{...(i.ext||{}),imdb:bridge.ext.imdb}}; }
     /* v380: the parallel LB hunt ran before IMDb proved this is
        a returning tvSeries; re-run it once with that identity so
        a clean no-page hunt settles proven absent, not failed. */
     if(need.lb&&l.lb==null&&!l.absentProven&&bridge.titleType==="tvSeries"){
       const l2=await ratingSourceFetch("lb",item,{})().catch(()=>null);
       if(l2&&(l2.lb!=null||l2.absentProven))
         l=await getCachedRatingSource("lb",item,async()=>l2,{...cacheOpts,bypassCache:true}); } } }
 if(((need.rt&&r.rt==null)||(need.lb&&l.lb==null))&&cands.length<3)
   pushC(await altTitle(title,item.year,type));
 cands.splice(6);
 if(debug)debug.altCandidates=cands;
 for(const alt of cands){
  if((!need.rt||r.rt!=null)&&(!need.lb||l.lb!=null)&&(!need.imdb||i.imdb!=null))break;
  const altItem={...item,title:alt,alt:title,titleType:item.titleType||i.titleType||null};
  const [r2,l2,i2]=await Promise.all([
   need.rt&&r.rt==null?ratingSourceFetch("rt",altItem,{debug})():r,
   need.lb&&l.lb==null?ratingSourceFetch("lb",altItem,{})():l,
   need.imdb&&i.imdb==null?ratingSourceFetch("imdb",altItem,{debug})():i]);
  /* Store an alternate-name success under the primary identity so
     the next visible batch reuses the proven slug by IMDb ID/title. */
  /* v376: an alternate-name identity proof (value OR explicit
     absent) replaces a primary failure; discarding absent/ext here
     turned proven states back into «تعذّر الجلب». */
  if(need.rt&&r.rt==null&&(r2.rt!=null||r2.absentProven))
    r=await getCachedRatingSource("rt",item,async()=>r2,{...cacheOpts,bypassCache:true});
  if(need.lb&&l.lb==null&&(l2.lb!=null||l2.absentProven))
    l=await getCachedRatingSource("lb",item,async()=>l2,{...cacheOpts,bypassCache:true});
  if(need.imdb&&i.imdb==null&&(i2.imdb!=null||i2.absentProven))
    i=await getCachedRatingSource("imdb",item,async()=>i2,{...cacheOpts,bypassCache:true});
 }
 return finish();
}


/* ===== 2026-12-25 critics + audience reviews (Ahmad) =====
   Sources stay separate and labelled, never blended into one
   invented verdict: Rotten Tomatoes critics; audience from IMDb
   (helpfulness-sorted user reviews), Rotten Tomatoes audience and
   Letterboxd popular reviews. Short attributed excerpts only
   (<=320 chars) with a link to the full review at its source;
   spoiler/profanity-flagged items are excluded. Arabic is
   translated server-side in parallel; Arabic originals pass
   through untouched, and a failed translation keeps the original
   labelled as such instead of inventing Arabic. */
const reviewTextOf=v=>decodeEntities(String(v||"").replace(/<br\s*\/?>/gi," ").replace(/<\/p>/gi," ")).replace(/\s+/g," ").trim();
const reviewExcerpt=(v,max=320)=>{ const t=reviewTextOf(v); if(t.length<=max) return t;
  const cut=t.slice(0,max), end=Math.max(cut.lastIndexOf(". "),cut.lastIndexOf("! "),cut.lastIndexOf("? "),cut.lastIndexOf("؟ "));
  return (end>150?cut.slice(0,end+1):cut.replace(/\s+\S*$/,""))+"…"; };
export function reviewDateFields(v){
  const t=String(v||"").trim(); if(!t) return {date:null,dateApprox:false,dateLabel:null};
  const iso=t.match(/\d{4}-\d{2}-\d{2}/)?.[0];
  if(iso) return {date:iso,dateApprox:false,dateLabel:null};
  if(/^(\d+)\s+(day|week|month|year)s?\s+ago$/i.test(t)||/^(yesterday|today)$/i.test(t))
    return {date:null,dateApprox:true,dateLabel:t};
  const d=new Date(t);
  return Number.isNaN(d.getTime())?{date:null,dateApprox:false,dateLabel:null}
    :{date:d.toISOString().slice(0,10),dateApprox:false,dateLabel:null};
}
const reviewDateOf=v=>reviewDateFields(v).date;

/* v369 (Ahmad screenshot: Odie Henderson/Boston Globe twice —
   RT 3/4 and Metacritic 75/100): aggregators syndicate the SAME
   publication review and convert its score to their own scale.
   Dedupe generally by critic + publication + normalized original
   text similarity + nearby date, BEFORE translation (one text is
   translated once) and before the 6-card cap (a distinct review
   backfills). Distinct reviews by the same critic stay separate:
   identity alone never merges, the words must match. The merged
   card keeps every source badge, score, date and link. */
const reviewNorm=v=>decodeEntities(String(v||"")).normalize("NFKD")
  .replace(/[\u0300-\u036f]/g,"").toLowerCase()
  .replace(/[^\p{L}\p{N}]+/gu," ").trim();
const reviewTokens=v=>reviewNorm(v).split(" ").filter(Boolean);
const reviewGenericAuthor=v=>/^(ناقد|مشاهد|عضو|critic|audience)/i.test(String(v||"").trim());
function reviewTextSimilarity(a,b){
  const na=reviewNorm(a),nb=reviewNorm(b);
  if(!na||!nb) return 0;
  if(na===nb) return 1;
  const [short,long]=na.length<=nb.length?[na,nb]:[nb,na];
  if(short.length>=40&&long.includes(short)) return .97;
  const ta=new Set(reviewTokens(a)),tb=new Set(reviewTokens(b));
  if(Math.min(ta.size,tb.size)<8) return 0;
  let hit=0; for(const t of ta) if(tb.has(t)) hit++;
  const containment=hit/Math.min(ta.size,tb.size);
  const jaccard=hit/(ta.size+tb.size-hit);
  const shingles=t=>{ const w=[...t],out=new Set();
    for(let i=0;i+2<w.length;i++) out.add(w.slice(i,i+3).join(" ")); return out; };
  const sa=shingles(ta),sb=shingles(tb); let shit=0;
  for(const t of sa) if(sb.has(t)) shit++;
  const shingle=sa.size&&sb.size?shit/Math.min(sa.size,sb.size):0;
  return Math.max(containment*.92+jaccard*.08,shingle);
}
function reviewSameWork(a,b){
  const aa=reviewNorm(a.author),ab=reviewNorm(b.author);
  const pa=reviewNorm(a.publication),pb=reviewNorm(b.publication);
  const authorOk=aa&&aa===ab;
  const pubOk=pa&&pa===pb;
  if(!authorOk&&!(pubOk&&(reviewGenericAuthor(a.author)||reviewGenericAuthor(b.author)||!aa||!ab))) return false;
  if(pa&&pb&&!pubOk&&!(authorOk&&reviewTextSimilarity(a.original||a.text,b.original||b.text)>=.96)) return false;
  const score=reviewTextSimilarity(a.original||a.text,b.original||b.text);
  if(score<.78) return false;
  const da=Date.parse(a.date||""),db=Date.parse(b.date||"");
  if(Number.isFinite(da)&&Number.isFinite(db)&&Math.abs(da-db)>21*86400e3&&score<.96) return false;
  return true;
}
const reviewSourceEntries=r=>Array.isArray(r?.sources)&&r.sources.length
  ?r.sources.map(x=>({source:x.source,rating:x.rating||null,url:x.url||r.url||"",date:x.date||null}))
  :[{source:r.source,rating:r.rating||null,url:r.url||"",date:r.date||null}];
function mergeReviews(a,b){
  const sources=[]; const seen=new Set();
  for(const x of [...reviewSourceEntries(a),...reviewSourceEntries(b)]){
    const k=[x.source,x.url,x.rating].join("|"); if(seen.has(k)) continue;
    seen.add(k); sources.push(x); }
  const rank=r=>(r.translated?2:0)+Math.min(1,String(r.text||"").length/400);
  const base=rank(b)>rank(a)?b:a, other=base===a?b:a;
  const dates=[a.date,b.date].filter(Boolean).sort();
  return {...other,...base,
    author:reviewGenericAuthor(base.author)&&!reviewGenericAuthor(other.author)?other.author:base.author,
    publication:base.publication||other.publication||null,
    headline:base.headline||other.headline||null,
    date:dates[0]||null,helpful:Math.max(a.helpful||0,b.helpful||0)||null,
    source:sources[0].source,rating:sources[0].rating,url:sources[0].url,sources};
}
export function dedupeReviews(list){
  const out=[];
  for(const r of list||[]){ if(!r||!String(r.text||"").trim()) continue;
    const i=out.findIndex(x=>reviewSameWork(x,r));
    if(i>=0) out[i]=mergeReviews(out[i],r);
    else out.push({...r,sources:reviewSourceEntries(r)}); }
  return out;
}
export function parseImdbReviews(data,titleId){
  const edges=data?.title?.reviews?.edges||[];
  return edges.map(e=>e?.node).filter(Boolean).filter(n=>!n.spoiler).map(n=>({
    source:"imdb",kind:"audience",author:n.author?.nickName||n.author?.username?.text||"مشاهد على IMDb",
    publication:null,rating:n.authorRating!=null?`${n.authorRating}/10`:null,
    headline:reviewExcerpt(n.summary?.originalText||"",120)||null,
    text:reviewExcerpt(n.text?.originalText?.plainText||n.text?.originalText?.markdown||n.summary?.originalText||""),
    ...reviewDateFields(n.submissionDate),helpful:n.helpfulness?.upVotes??null,
    url:n.id?`https://www.imdb.com/review/${n.id}/`:(titleId?`https://www.imdb.com/title/${titleId}/reviews/`:"https://www.imdb.com/")
  })).filter(r=>r.text.length>=20);
}
async function imdbReviews(title,year,type,id,alt){
  const tt=/^tt\d+$/.test(String(id||""))?id:await resolveTitleId(title,year,type,alt).catch(()=>null);
  if(!tt) return [];
  const data=await graphql(`query($id:ID!){title(id:$id){reviews(first:12,sort:{by:HELPFULNESS_SCORE,order:DESC}){total edges{node{id spoiler author{nickName} authorRating summary{originalText} text{originalText{plainText}} submissionDate helpfulness{upVotes downVotes}}}}}}`,{id:tt},"US",10000);
  return parseImdbReviews(data,tt).slice(0,3);
}
/* RT title pages embed featured critic+audience reviews as JSON.
   Walk every embedded JSON object generically (shape-tolerant):
   critic = reviewQuote, audience = review+displayName. */
/* 2026-12-26 (Ahmad: «هل مفيش اراء نقاد» — critics always 0):
   verified live, RT title pages embed NO critic JSON (reviewQuote
   count 0 on Fight Club / Close Encounters, both with hundreds of
   critic reviews); featured critics are server-rendered
   <review-card-critic> slots (name/publication/timestamp/rating
   sentiment+score/review/review-link), while audience reviews are
   the embedded JSON. Parse the cards; the JSON walk stays as a
   shape-tolerant fallback. Unreleased titles honestly yield none. */
export function parseRtCriticCards(html,pageUrl){
  const out=[],seen=new Set();
  const slot=(card,name)=>{ const m=card.match(new RegExp(`<(?:rt-link|span|div)[^>]*slot="${name}"[^>]*>([\\s\\S]*?)</(?:rt-link|span|div)>`,"i"));
    return m?reviewTextOf(m[1].replace(/<[^>]+>/g," ")):""; };
  for(const card of String(html||"").match(/<review-card-critic[\s\S]*?<\/review-card-critic>/gi)||[]){
    const text=reviewExcerpt(slot(card,"review")); if(text.length<20) continue;
    const author=slot(card,"name")||"ناقد على Rotten Tomatoes";
    const k=(author+"|"+text).toLowerCase(); if(seen.has(k)) continue; seen.add(k);
    const ratingHtml=card.match(/slot="rating"[^>]*>([\s\S]*?)<\/div>/i)?.[1]||"";
    const score=reviewTextOf(ratingHtml.replace(/<[^>]+>/g," "));
    const sentiment=/sentiment="(POSITIVE|NEGATIVE)"/i.exec(ratingHtml)?.[1];
    const link=card.match(/slot="review-link"[^>]*href="([^"]+)"/i)?.[1]
      ||card.match(/href="([^"]+)"[^>]*slot="review-link"/i)?.[1]||"";
    out.push({source:"rottentomatoes",kind:"critic",author,
      publication:slot(card,"publication")||null,
      rating:score||(sentiment==="POSITIVE"?"إيجابي":sentiment==="NEGATIVE"?"سلبي":null),
      headline:null,text,...reviewDateFields(slot(card,"timestamp")),
      helpful:null,url:/^https?:\/\//.test(link)?decodeEntities(link):pageUrl});
    if(out.length>=4) break;
  }
  return out;
}
export function parseRtReviews(html,pageUrl){
  const critics=[],audience=[],seen=new Set();
  const push=(list,r)=>{ const k=(r.author+"|"+r.text).toLowerCase(); if(seen.has(k)||r.text.length<20) return; seen.add(k); list.push(r); };
  const walk=(o,depth=0)=>{ if(!o||typeof o!=="object"||depth>14) return;
    if(Array.isArray(o)){ o.forEach(x=>walk(x,depth+1)); return; }
    if(typeof o.reviewQuote==="string"&&o.reviewQuote.trim()){
      push(critics,{source:"rottentomatoes",kind:"critic",
        author:o.critic?.displayName||o.critic?.name||"ناقد على Rotten Tomatoes",
        publication:o.publication?.name||null,
        rating:o.originalScore?String(o.originalScore):(o.scoreSentiment==="POSITIVE"?"إيجابي":o.scoreSentiment==="NEGATIVE"?"سلبي":null),
        headline:null,text:reviewExcerpt(o.reviewQuote),...reviewDateFields(o.createDate||o.date),
        helpful:null,url:/^https?:\/\//.test(o.publicationReviewUrl||"")?o.publicationReviewUrl:pageUrl});
    } else if(typeof o.review==="string"&&o.review.trim()&&(o.displayName||o.user?.displayName)&&!o.hasSpoilers&&!o.hasProfanity){
      const stars=typeof o.rating==="string"&&o.rating.startsWith("STAR_")?o.rating.replace("STAR_","").replace("_",".")+"/5":null;
      push(audience,{source:"rottentomatoes",kind:"audience",
        author:o.displayName||o.user?.displayName||"مشاهد على Rotten Tomatoes",publication:null,
        rating:stars,headline:null,text:reviewExcerpt(o.review),...reviewDateFields(o.createDate||o.date),
        helpful:null,url:pageUrl});
    }
    Object.values(o).forEach(x=>walk(x,depth+1)); };
  const scripts=String(html||"").match(/<script[^>]*>([\s\S]*?)<\/script>/gi)||[];
  for(const sc of scripts){ const body=sc.replace(/^<script[^>]*>/i,"").replace(/<\/script>$/i,"").trim();
    if(body.length<40||body.length>4000000) continue;
    try{ walk(JSON.parse(body)); }catch{
      /* escaped JSON inside a JS string: unescape once, retry */
      try{ walk(JSON.parse(JSON.parse('"'+body.replace(/\\/g,"\\\\").replace(/"/g,'\\"')+'"'))); }catch{}
    } }
  for(const c of parseRtCriticCards(html,pageUrl)) push(critics,c);
  return {critics:critics.slice(0,4),audience:audience.slice(0,3)};
}
async function rtReviews(title,year,type,rtExt,alt){
  let ext=/^(m|tv)\/[a-z0-9_-]+$/i.test(String(rtExt||""))?rtExt:null;
  if(!ext){ const r=await rtLookup(title,year,type,null,false,alt).catch(()=>null); ext=r?.ext?.rottentomatoes||null;
    if(!ext&&alt){ const r2=await rtLookup(alt,year,type,null,false,title).catch(()=>null); ext=r2?.ext?.rottentomatoes||null; } }
  if(!ext) return {critics:[],audience:[]};
  const pageUrl=`https://www.rottentomatoes.com/${ext}`;
  const html=await rtFetchPage(ext,{"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36","Accept-Language":"en-US,en;q=0.9"});
  /* A cached ext is not identity: the page must prove title/year. */
  const identity=parseRtPageIdentity(html);
  if(![title,alt].filter(Boolean).some(n=>rtIdentityOk(identity,n,year,type)))
    return {critics:[],audience:[]};
  return parseRtReviews(html,pageUrl);
}
/* Letterboxd film page popular reviews (server-rendered). */
export function parseLbReviews(html,slug){
  const out=[],seen=new Set();
  const chunks=String(html||"").split(/<(?:article|li)\b[^>]*class="[^"]*(?:production-viewing|film-detail)[^"]*"[^>]*>/i).slice(1);
  for(const chunk of chunks){
    if(/contains-spoilers|spoiler/i.test(chunk.slice(0,600))) continue;
    const body=chunk.match(/<div[^>]*class="[^"]*(?:js-review-body|body-text)[^"]*"[^>]*>([\s\S]*?)<\/div>/i)?.[1]||"";
    const text=reviewExcerpt(body); if(text.length<15) continue;
    const nameM=chunk.match(/<a[^>]+href="\/([a-z0-9_-]+)\/film\/[^"]*"[^>]*>([\s\S]*?)<\/a>/i)
      ||chunk.match(/<a[^>]+class="[^"]*(?:name|avatar)[^"]*"[^>]+href="\/([a-z0-9_-]+)\/"[^>]*>([\s\S]*?)<\/a>/i);
    const author=reviewTextOf(nameM?.[2]||"").replace(/^Review by\s*/i,"")||nameM?.[1]||"عضو Letterboxd";
    const rated=chunk.match(/rated-(\d{1,2})\b/i)?.[1];
    const link=chunk.match(/href="(\/[a-z0-9_-]+\/film\/[a-z0-9-]+\/(?:\d+\/)?)"/i)?.[1];
    const k=(author+"|"+text).toLowerCase(); if(seen.has(k)) continue; seen.add(k);
    out.push({source:"letterboxd",kind:"audience",author,publication:null,
      rating:rated?(Number(rated)/2).toFixed(1).replace(/\.0$/,"")+"/5":null,headline:null,text,
      ...reviewDateFields(chunk.match(/datetime="([^"]+)"/i)?.[1]),helpful:null,
      url:link?`https://letterboxd.com${link}`:`https://letterboxd.com/film/${slug}/reviews/by/activity/`});
    if(out.length>=3) break;
  }
  return out;
}
async function lbReviews(title,year,lbExt,alt,id){
  let slug=/^[a-z0-9-]+$/i.test(String(lbExt||""))?lbExt:null;
  if(!slug){ const l=await lbLookup(title,year,{imdbId:id,alt}).catch(()=>null); slug=l?.ext?.letterboxd||null;
    if(!slug&&alt){ const l2=await lbLookup(alt,year,{imdbId:id,alt:title}).catch(()=>null); slug=l2?.ext?.letterboxd||null; } }
  if(!slug) return [];
  const html=await fetchText(`https://letterboxd.com/film/${slug}/`);
  const pg=parseLetterboxdPage(html);
  if(pg.name&&![title,alt].filter(Boolean).some(n=>normU(pg.name)===normU(n))) return [];
  if(year&&pg.year&&Math.abs(pg.year-year)>1) return [];
  if(/^tt\d+$/.test(String(id||""))&&pg.imdbId&&pg.imdbId!==id) return [];
  return parseLbReviews(html,slug);
}

/* 2026-12-26 (Ahmad: «وبالنسبه لmetacritic… ايه رأيك نضيفه هو
   كمان» — agreed): Metacritic joins Rotten Tomatoes as a critics
   source. Its own frontend reviews JSON (backend.metacritic.com,
   keyless) carries quote/score(0-100)/date/publication; identity is
   proven against the title page JSON-LD (exact title, year ±1 for
   US-release lag — Omar 2013 = Metacritic 2014, Metascore 75/28)
   before any review is accepted, so a same-name work can never
   donate its critics. Metascore travels with the reviews. */
export function parseMetacriticPage(html){
  const nodes=[];
  for(const m of String(html||"").matchAll(/<script[^>]*type="application\/ld\+json"[^>]*>([\s\S]*?)<\/script>/gi)){
    try{ const j=JSON.parse(m[1]);
      const walk=v=>{ if(!v||typeof v!=="object") return;
        if(Array.isArray(v)){ v.forEach(walk); return; }
        nodes.push(v); Object.values(v).forEach(walk); };
      walk(j);
    }catch{}
  }
  const score=n=>{ const types=[].concat(n["@type"]||[]).join(" ");
    return (/\b(Movie|TVSeries|TVSeason)\b/.test(types)?4:0)
      +(n.aggregateRating?.ratingValue!=null?2:0)+(n.datePublished?1:0); };
  const best=nodes.filter(n=>n&&typeof n==="object"&&n.name&&score(n)>0)
    .sort((a,b)=>score(b)-score(a))[0];
  if(!best) return null;
  const agg=best.aggregateRating||{};
  return {title:String(best.name),year:Number(String(best.datePublished||best.releaseDate||"").slice(0,4))||null,
    metascore:agg.ratingValue!=null?Number(agg.ratingValue):null,
    metascoreCount:agg.reviewCount!=null?Number(agg.reviewCount):null};
}
export function parseMetacriticReviews(j,pageUrl){
  const items=j?.data?.items||j?.items||[];
  const out=[],seen=new Set();
  for(const it of items){
    const text=reviewExcerpt(it?.quote||it?.text||"");
    if(text.length<20) continue;
    const publication=reviewTextOf(it.publicationName||it.publication?.name||it.publication||"")||null;
    const author=reviewTextOf(it.authorName||it.author?.name||it.author||"")||publication||"ناقد على Metacritic";
    const k=(author+"|"+publication+"|"+text).toLowerCase();
    if(seen.has(k)) continue; seen.add(k);
    const rawUrl=it.reviewUrl||it.url||it.link||"";
    out.push({source:"metacritic",kind:"critic",author,
      publication:publication&&publication!==author?publication:null,
      rating:it.score!=null&&it.score!==""?`${it.score}/100`:null,
      headline:null,text,...reviewDateFields(it.date||it.publishedDate),
      helpful:null,url:/^https?:\/\//.test(rawUrl)?decodeEntities(rawUrl):pageUrl});
    if(out.length>=4) break;
  }
  return out;
}
async function metacriticReviews(title,year,type,alt,deadline=0){
  const kind=/^(tv|series|episode)$/i.test(type||"")?"tv":"movie";
  const noun=kind==="tv"?"shows":"movies";
  const bases=[...new Set([title,alt].filter(Boolean).map(slugify).filter(Boolean))];
  const slugs=[];
  for(const b of bases){ slugs.push(b); if(year) slugs.push(`${b}-${year}`,`${b}-${year+1}`); }
  for(const slug of [...new Set(slugs)]){
    if(deadline&&Date.now()>deadline) break;
    try{
      const pageUrl=`https://www.metacritic.com/${kind}/${slug}/`;
      const html=await fetchText(pageUrl,{"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36","Accept-Language":"en-US,en;q=0.9"});
      const meta=parseMetacriticPage(html);
      if(!meta) continue;
      const titleOk=[title,alt].filter(Boolean).some(n=>normU(n)===normU(meta.title));
      if(!titleOk) continue;
      if(year&&(!meta.year||Math.abs(meta.year-year)>1)) continue;
      const r=await fetchTimeout(`https://backend.metacritic.com/reviews/metacritic/critic/${noun}/${slug}/web?offset=0&limit=10&filterBySentiment=all&sort=date`,
        {headers:{"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",Accept:"application/json"}},8000);
      if(!r.ok) continue;
      const j=await r.json().catch(()=>null);
      const critics=parseMetacriticReviews(j,pageUrl+"critic-reviews/");
      if(critics.length||meta.metascore!=null)
        return {critics,metascore:meta.metascore,metascoreCount:meta.metascoreCount,url:pageUrl};
    }catch{}
  }
  return {critics:[],metascore:null,metascoreCount:null,url:null};
}
async function translateReview(r,deadline=0,names){
  const ar=/[\u0600-\u06FF]/;
  const one=async t=>{ if(!t||isArabicDominant(t)) return {text:t,translated:false};
    /* budget exhausted: return the original labelled — the client
       translates on-device from the user's own IP (heal path) */
    const left=deadline?deadline-Date.now():Infinity;
    if(left<1200) return {text:t,translated:false};
    const j=await Promise.race([
      translateLookup(t,names).catch(()=>null),
      new Promise(res=>setTimeout(()=>res(null),left))]);
    return j?.text&&ar.test(j.text)?{text:j.text,translated:true}:{text:t,translated:false}; };
  const body=await one(r.text); const head=await one(r.headline); /* no-lag: max 2 text lookups total */
  return {...r,text:body.text,headline:head.text||null,translated:body.translated,
    original:body.translated?r.text:null};
}
async function reviewsLookup(title,year,type,id,alt,rtExt,lbExt){
  if(!String(title||"").trim()) throw Object.assign(new Error("أرسل title"),{status:400});
  /* 2026-12-28 (Ahmad: «تعذّر جلب الآراء الآن»): this pipeline was
     unbounded — sequential slug/candidate hunts per source, then
     up to 12 reviews x body+headline through engines whose worst
     case is ~19s each — so on a slow day the worker answered long
     after the client's 16s single attempt had given up. One total
     budget now: sources get the first slice, translation the rest,
     and whatever is ready ships (untranslated stays labelled and
     the client heals it on-device). */
  const deadline=Date.now()+18000; /* v362: translation gets a real slice; client heals in parallel too */
  const bounded=(promise,fallback,source,ms)=>{
    let timer; return Promise.race([
      promise.then(v=>{clearTimeout(timer);return v;}),
      new Promise(res=>{ timer=setTimeout(()=>{
        failedSources.push(source); res(fallback); },ms); })])
      .catch(()=>{ clearTimeout(timer); failedSources.push(source); return fallback; }); };
  const failedSources=[];
  const [rt,imdb,lb,mc]=await Promise.all([
    bounded(rtReviews(title,year,type,rtExt,alt),{critics:[],audience:[]},"rottentomatoes",8000),
    bounded(imdbReviews(title,year,type,id,alt),[],"imdb",8000),
    bounded(lbReviews(title,year,lbExt,alt,id),[],"letterboxd",8000),
    bounded(metacriticReviews(title,year,type,alt,Date.now()+7000),{critics:[],metascore:null,metascoreCount:null,url:null},"metacritic",8000)]);
  /* v369: interleave every candidate, dedupe syndicated copies,
     THEN cap at 6 unique displayed reviews so distinct work
     backfills and translation runs once per unique text. */
  const interleave=pools=>{ const out=[];
    for(let i=0;;i++){ let added=false;
      for(const pool of pools){ if(pool[i]){ out.push(pool[i]); added=true; } }
      if(!added) return out; } };
  const critics=dedupeReviews(interleave([rt.critics,mc.critics])).slice(0,6);
  const audience=dedupeReviews(interleave([imdb,rt.audience,lb])).slice(0,6);
  /* 2026-12-26 (Ahmad: «ليه ترجمة النقاد غير متاحه»): every review
     translated in one parallel burst — concurrent calls shared one
     Bing session and it died, so all critics fell back to English.
     Bounded queue (3 at a time) keeps the session alive. */
  const translateAll=async list=>{ const out=new Array(list.length); let next=0;
    const worker=async()=>{ while(next<list.length){ const i=next++; out[i]=await translateReview(list[i],deadline,[title,alt,list[i].author,list[i].publication].filter(Boolean)); } };
    await Promise.all(Array.from({length:Math.min(2,list.length)},worker)); return out; }; /* v362 no-lag: max 2 text lookups total — one shared Bing session historically died at 3+ bursts; English ships labelled and client heals at 2 */
  /* 2026-12-27: critics+audience ran as two parallel queues (6
     workers) sharing ONE Bing session — the burst killed it and
     every review fell back to English (Ahmad's screenshot).
     One shared queue, 2 at a time, session stays alive. */
  const bothAr=await translateAll([...critics,...audience]);
  const criticsAr=bothAr.slice(0,critics.length),audienceAr=bothAr.slice(critics.length);
  const untranslated=[...criticsAr,...audienceAr]
    .some(r=>!r.translated&&!isArabicDominant(r.text||""));
  if(untranslated&&!failedSources.includes("translation")) failedSources.push("translation");
  return {ok:true,source:"reviews",title,year:year||null,critics:criticsAr,audience:audienceAr,
    metascore:mc.metascore??null,metascoreCount:mc.metascoreCount??null,metacriticUrl:mc.url||null,
    sources:{rottentomatoes:rt.critics.length+rt.audience.length>0,metacritic:mc.critics.length>0,imdb:imdb.length>0,letterboxd:lb.length>0},
    ...completeness(failedSources,criticsAr.length+audienceAr.length>0)};
}

/* v86 actual availability (Ahmad: «أين أشاهده؟ يجيب المتاح فعلًا»):
   JustWatch public GraphQL, country-aware. Verified live 22 Dec 2026 EG:
   Avengers: Doomsday -> CINEMA VOX Cinemas (egy.voxcinemas.com/...),
   Dune: Part Three -> CINEMA VOX, Ray Gunn -> FLATRATE Netflix,
   Breaking Bad -> FLATRATE Netflix. Exact title (+year/type) match only;
   no match = offers:[] honestly, never a guessed platform. */
async function whereSearch(title,year,type,country){
 const cc=/^[A-Z]{2}$/.test(String(country||"").toUpperCase())?String(country).toUpperCase():"EG";
 const q="query($country:Country!,$language:Language!,$first:Int!,$filter:TitleFilter!){popularTitles(country:$country,first:$first,filter:$filter){edges{node{id objectType offers(country:$country,platform:WEB){monetizationType presentationType retailPrice(language:$language) currency standardWebURL package{clearName shortName icon(profile:S100)}} content(country:$country,language:$language){title originalReleaseYear fullPath}}}}}";
 const res=await fetchTimeout("https://apis.justwatch.com/graphql",{method:"POST",
  headers:{"Content-Type":"application/json","User-Agent":UA},
  body:JSON.stringify({query:q,variables:{country:cc,language:"en",first:8,filter:{searchQuery:title}}})},6000);
 if(!res.ok) throw Object.assign(new Error("تعذّر جلب التوفر الآن"),{status:502});
 const j=await res.json();
 const edges=(j?.data?.popularTitles?.edges||[]).map(e=>e.node).filter(Boolean);
 const want=/^(tv|series|episode|anime)$/i.test(type||"")?"SHOW":"MOVIE";
 const pool=[...new Map(edges.filter(n=>{
   const y=n.content?.originalReleaseYear;
   return normU(n.content?.title||"")===normU(title)&&n.objectType===want
     &&(!year||(y&&Math.abs(y-year)<=1));
 }).map(n=>[n.id||n.content?.fullPath||n.content?.title,n])).values()];
 const exactPool=year?pool.filter(n=>n.content?.originalReleaseYear===year):pool;
 const hits=exactPool.length?exactPool:pool;
 if(hits.length!==1) return {ok:true,source:"justwatch",title,year:year||null,country:cc,
   matched:null,offers:[],ambiguous:hits.length>1,complete:false,partial:true,failedSources:[]};
 const hit=hits[0];
 const seen=new Set(),offers=[];
 for(const o of hit.offers||[]){
   const key=[o.monetizationType,o.package?.shortName||o.package?.clearName||"",
     o.presentationType||"",o.retailPrice||"",o.currency||""].join("|");
   if(seen.has(key)||!o.standardWebURL) continue; seen.add(key);
   const icon=typeof o.package?.icon==="string"?(o.package.icon.startsWith("http")?o.package.icon:"https://images.justwatch.com"+o.package.icon.replace(".{format}",".png")):null;
   offers.push({type:o.monetizationType,provider:o.package?.clearName||"",short:o.package?.shortName||"",
     url:o.standardWebURL,presentation:o.presentationType||null,
     price:o.retailPrice||null,currency:o.currency||null,icon});
 }
 const order={CINEMA:0,FLATRATE:1,FREE:2,ADS:3,RENT:4,BUY:5};
 offers.sort((a,b)=>(order[a.type]??9)-(order[b.type]??9));
 return {ok:true,source:"justwatch",title,year:year||null,country:cc,
   matched:hit.content?.title||title,matchedYear:hit.content?.originalReleaseYear||null,
   justwatchUrl:hit.content?.fullPath?"https://www.justwatch.com"+hit.content.fullPath:null,offers,
   complete:true,partial:false,failedSources:[]};
}

async function whereLookup(title,year,type,country){
 /* v183 (Ahmad 21:43, The Witch EG): matched title with zero offers
    used to fall into a sequential Wikipedia alt-name hunt + a second
    JustWatch search — the slowest possible path for exactly the
    "not available here" answer, although identity was already
    proven. Matched = final (offers or honest none). Only an
    UNMATCHED title hunts an alternate name, and that hunt starts in
    parallel with the first search instead of after it. */
 const altP=altTitle(title,year,type).catch(()=>null);
 const first=await whereSearch(title,year,type,country);
 if(first.matched) return first;
 const alt=await altP;
 if(!alt) return first;
 const second=await whereSearch(alt,year,type,country);
 return second.offers.length?{...second,title}:first;
}

/* v94/v109 /poster: IMDb official primaryImage, exact title+year+type.
   ROOT CAUSE of the live nulls (23:44): IMDb DOES return the right
   film, under a different name than the one asked for —
   "Sleepless Nights" 2003 comes back as "Sahar el layaly" (first
   hit, poster present) and was rejected by strict name equality;
   Wikipedia alt-title returned the same English name, so no second
   name was ever searched. "Ghost in the Shell" 1995 (anime) is
   indexed as "Kôkaku kidôtai" and the English search's first 8 hits
   are the 2017 film + extras (the 1995 movie is hit #15).
   Fix, server-side so every client benefits: known alternate names
   both directions, searches in parallel (each name + name+year),
   first:20, acceptance against ANY known name with year±1+type,
   Wikipedia "romanized:" name discovery, AniList cover fallback
   for anime. Official art or honest null — never a wrong poster. */
/* Verified official key art for works NO chain source carries
   (2026-12-26 The Real Finding Nemo: NatGeo key art exists —
   title treatment, Jan 21 — but IMDb tt34688190 primaryImage,
   RT default gif, TVMaze, iTunes and Wikipedia all have none,
   so the calendar showed a drawn cover). Landscape official
   art whole/contain beats a drawn cover. Only hand-verified
   official art belongs here. */
const POSTER_OVERRIDES={
 "the real finding nemo":"https://whatsondisneyplus.b-cdn.net/wp-content/uploads/2026/12/real-finding-nemo.webp",
};
/* Verified CLEAN official art pinned by exact identity, for works
   whose largest/primary variant is UI-motif art (Artificial 2026:
   the Save/Delete crowd teaser is an official first poster, but
   Ahmad rejected it as a UI screenshot; the later NEON theatrical
   poster — Garfield on the forest path, 800x1200 exact 2:3,
   content-inspected 2026-12-29 — is the clean famous poster).
   A pin matches only exact title+year+type, and a supplied
   director must agree; it never poses for a same-name work. */
export const CLEAN_POSTER_PINS=[
 {title:"Artificial",year:2026,type:"movie",director:"Luca Guadagnino",
  poster:"https://tampatheatre.org/wp-content/uploads/2026/12/Artificial_Poster.png",
  width:800,height:1200,band:0},
];
export function cleanPosterPin(title,year,type,identity){
 const want=/^(tv|series|episode|show)$/i.test(type||"")?"series":(type||"movie");
 const directors=String(identity?.director||"").split(/[|;]/).map(v=>normU(v)).filter(Boolean);
 const limitedYear=Number(String(identity?.limitedReleaseDate||identity?.limitedIso||"").slice(0,4))||null;
 /* Work year, never release-scope year: a wide-expansion label
    (Artificial 2027) missed the 2026 pin and Save/Delete won.
    Shifted ±1 needs corroboration (limited opening in pin year
    or pinned director); adjacent same-name alone never matches.
    A supplied contradictory director always rejects. */
 const pin=CLEAN_POSTER_PINS.find(p=>{
  if(normU(p.title)!==normU(title)||want!==p.type) return false;
  if(directors.length&&!directors.includes(normU(p.director))) return false;
  const y=Number(year)||null;
  if(y===p.year) return true;
  if(!y||Math.abs(y-p.year)>1) return false;
  return limitedYear===p.year||directors.includes(normU(p.director)); });
 return pin?{ok:true,source:"clean-official-poster",title,year:pin.year,
  poster:pin.poster,band:pin.band,width:pin.width,height:pin.height,
  ratio:pin.width/pin.height,blur:false,complete:true,partial:false,
  failedSources:[],ext:/^tt\d+$/.test(String(identity?.imdbId||identity?.id||""))
   ?{imdb:String(identity.imdbId||identity.id)}:{}}:null;
}
const POSTER_ALIASES={
 "sleepless nights":["Sahar El Layaly","سهر الليالي"],
 "sahar el layaly":["Sleepless Nights"],
 "ghost in the shell":["Kôkaku kidôtai","Kokaku Kidotai","Koukaku Kidoutai"],
 "the yacoubian building":["Omaret Yakobean","عمارة يعقوبيان"],
 "omaret yakobean":["The Yacoubian Building"],
 "cairo station":["Bab el Hadid","باب الحديد"],
 "bab el hadid":["Cairo Station"],
 "divine intervention":["Yadon ilaheyya","يد إلهية"],
 "yadon ilaheyya":["Divine Intervention"],
 "i love cinema":["بحب السيما"],
 "diamond dust":["تراب الماس"],
 "beauty and the dogs":["على كف عفريت"],
 "asmaa":["أسماء"],
 "dr strangelove":["Dr. Strangelove or: How I Learned to Stop Worrying and Love the Bomb"],
 /* v165: anime series + live-action film, same title, both 2023 */
 "insomniacs after school":["Kimi wa Houkago Insomnia","Kimi wa Hokago Insomnia","Kimi wa Hōkago Insomunia"],
 "kimi wa houkago insomnia":["Insomniacs After School"],
 "yellow letters":["Gelbe Briefe"],
 "gelbe briefe":["Yellow Letters"],
 "sentimental value":["Affeksjonsverdi"],
};
/* v170: display title is English but IMDb primary art is often the
   original-language poster (Yellow Letters / GELBE BRIEFE). When
   the matched original title differs from the asked English title,
   prefer a US-storefront English poster; original art is fallback. */
async function englishPoster(title,year,type){
 try{
  /* v180: Apple TV artwork is landscape title-card art, never a
     portrait poster (Ertugrul banner with blur bars). English-written
     upgrade via iTunes is for MOVIES; series keep IMDb/TVMaze
     portrait key art, original language if no English poster. */
  if(/^(tv|series|episode|anime)$/i.test(type||"")) return null;
  const media="movie";
  const res=await fetchTimeout("https://itunes.apple.com/search?term="+encodeURIComponent(title)+"&media="+media+"&country=US&limit=25",{headers:{"User-Agent":UA}},6000);
  if(!res.ok) return null;
  const results=(await res.json())?.results||[];
  /* v179: was trackName||collectionName (collection never checked
     when a track existed) with missing-year acceptance — same-name
     art of another work/decade won. Strict identity now. */
  const m=results.find(x=>itunesPosterMatch(x,[title],year,media==="movie"?"movie":type));
  return m?m.artworkUrl100.replace("100x100","600x600"):null;
 }catch{ return null; }
}
/* 2026-12-25 (Yellow Letters): IMDb primaryImage was the TURKISH
   local-release poster (SARI ZARFLAR) while the display title is
   Yellow Letters and the original is Gelbe Briefe; iTunes US had
   nothing, so the local art won by default. General rule: when the
   original title differs from the English display title, prefer
   famous official art carrying the display/original title —
   iTunes US (English-written) first, then the en-Wikipedia infobox
   poster (conventionally the English/original theatrical poster,
   strict wikiPosterOk proof: exact page + film/series + year +
   poster file), and only then IMDb primaryImage, which may be any
   local release's art, as the honest fallback. */
async function wikiDisplayPoster(names,year,kind){
 for(const n of names){ try{
  const r=await fetchTimeout("https://en.wikipedia.org/w/api.php?action=query&generator=search&gsrsearch="+encodeURIComponent(n+" "+(year||""))+"&gsrlimit=5&prop=pageimages|description&pilicense=any&pithumbsize=780&format=json",{headers:{"User-Agent":"MMZ/1.0 (movie app; poster lookup)"}},6000);
  if(!r.ok) continue;
  const pages=Object.values((await r.json())?.query?.pages||{}).sort((a,b)=>(a.index||9)-(b.index||9));
  const pg=pages.find(pg=>wikiPosterOk(pg,n,kind,year));
  if(pg) return pg.thumbnail.source.split("?")[0];
 }catch{} }
 return null;
}
async function wikiRomanized(title,year,type){
 /* Wikipedia snippet: "Sleepless Nights (Arabic: سهر الليالي,
    romanized: Sahar El Layaly) is a 2003 Egyptian…" — the
    romanized/original name is exactly what IMDb indexes. */
 try{
  const q=encodeURIComponent(title+" "+(year||"")+" "+(/^(tv|series|episode)$/i.test(type||"")?"tv series":"film"));
  const res=await fetchTimeout("https://en.wikipedia.org/w/api.php?action=query&list=search&srsearch="+q+"&srlimit=5&format=json",
   {headers:{"User-Agent":"MMZ/1.0 (movie app; poster lookup)"}},6000);
  if(!res.ok) return null;
  const hits=(await res.json())?.query?.search||[];
  for(const h of hits){
   const snip=String(h.snippet||"").replace(/<[^>]+>/g," ").replace(/&#0?39;|&apos;/g,"'");
   if(!normT(snip).includes(normT(title))) continue;
   /* v117: altTitle returned people/lists live (Lorenzo Zurzolo,
      List of Breaking Bad episodes) — require a film/series page. */
   if(/^list of\b/i.test(h.title||"")) continue;
   if(!/\b(film|movie|television series|tv series|miniseries|limited series|anime)\b/i.test(snip+" "+(h.title||""))) continue;
   if(/\b(born|actor|actress|director|producer|screenwriter)\b/i.test(snip)&&!/\b(film|series)\b/i.test(h.title||"")) continue;
   const y=+(String(h.title+" "+snip).match(/\b(19|20)\d{2}\b/)?.[0]||0)||null;
   if(year&&y&&Math.abs(y-year)>1) continue;
   const m=snip.match(/romanized:\s*([^),;]+)/i)||snip.match(/original title[^:]*:\s*([^),;]+)/i);
   const name=m?.[1]?.trim();
   if(name&&normU(name)!==normU(title)) return name;
  }
 }catch{}
 return null;
}
async function anilistPoster(title,year){
 try{
  /* Page scan, not single Media(search): a season-2/3 query returns
     season 1 first and the exact check then rejects its cover —
     the client learned this in v165, the worker never did. */
  const data=await anilistGql("query($s:String){Page(page:1,perPage:10){media(search:$s,type:ANIME,sort:SEARCH_MATCH){id title{english romaji} synonyms seasonYear startDate{year} format coverImage{extraLarge large medium}}}}",{s:title});
  const list=data?.Page?.media||[];
  const matches=[...new Map(list.filter(x=>[x.title?.english,x.title?.romaji,...(x.synonyms||[])].filter(Boolean)
      .some(n=>normU(n)===normU(title))
    &&(!year||((x.seasonYear||x.startDate?.year)&&Math.abs((x.seasonYear||x.startDate.year)-year)<=1)))
    .map(x=>[x.id,x])).values()];
  const exact=matches.filter(x=>(x.seasonYear||x.startDate?.year)===year);
  const pool=exact.length?exact:matches;
  if(pool.length!==1) return null;
  const md=pool[0];
  const rawPoster=md.coverImage?.extraLarge||md.coverImage?.large;
  const poster=rawPoster&&!/\/default\.(?:jpg|png)/i.test(rawPoster)?rawPoster:null;
  return poster?{ok:true,source:"anilist-poster",title,year:year||null,poster,ext:md.id?{anilist:md.id}:{}}:null;
 }catch{ return null; }
}

/* 2026-12-28 (Ahmad chose «مسار TMDB بالمفتاح»): TMDB is the one
   source that lists EVERY poster variant with aspect/width/
   language/votes, so the canonical decision can pick a true 2:3
   official poster before first paint instead of filling bars.
   The key lives ONLY in the Worker secret TMDB_API_KEY — never in
   code, never sent to the client. Identity is strict: /find by
   IMDb id when known, else exact title/original + year±1 with a
   unique pool (ambiguity = no art, never a same-name neighbour).
   No key = honest partial (failedSources tmdb-no-key) and every
   existing source keeps working exactly as before. */
export const tmdbPosterBand=ratio=>ratio>0?1-Math.min(ratio,2/3)/Math.max(ratio,2/3):1;
/* v334 (Ahmad 2026-12-29 «نخلي دايما البوستر الرسمي الاحدث هو
   الافتراضي»): TMDB's images list carries NO upload date, so
   recency is only ever explicit evidence from the work's own
   /changes feed (added poster + time, last 14 days) — never
   guessed from order, size or votes. Latest wins ONLY inside
   the safeguards: same proven work (caller fetched by id),
   true 2:3, same language tier (English, then textless, then
   original language, then other), same quality tier, and clean
   art (UI-screenshot names rejected outright). Recency alone
   does not prove OFFICIAL: TMDB uploads are community art, so a
   newly added poster (Harry Potter 2026-12-29: book-cover-like
   castle art, 1 vote) must be corroborated — primary
   poster_path or a meaningful community vote (>=5) — before it
   may demote a corroborated primary/voted poster. Among equally
   corroborated (or equally uncorroborated) art, latest wins, so
   a genuinely new official poster still becomes the default
   once TMDB/community corroborates it. A newer foreign,
   barred, tiny or UI-motif poster never demotes the famous
   primary; with no recency evidence the primary/voted poster
   stays exactly as before. */
export function parseTmdbPosterChanges(changes){
 const addedAt={};
 for(const group of (Array.isArray(changes?.changes)?changes.changes:[])){
  if(group?.key!=="images") continue;
  for(const item of (Array.isArray(group.items)?group.items:[])){
   if(item?.action!=="added") continue;
   const path=item?.value?.poster?.file_path;
   const at=Date.parse(String(item?.time||"").replace(" UTC","Z").replace(" ","T"));
   if(typeof path==="string"&&/^\/[\w.\-]+$/.test(path)&&Number.isFinite(at))
    addedAt[path]=Math.max(addedAt[path]||0,at);
  }
 }
 return addedAt;
}
export function pickTmdbPoster(posters,primaryPath=null,opts={}){
 const original=opts?.originalLanguage||null;
 const addedAt=opts?.addedAt||{};
 const langRank=l=>l==="en"?0:!l?1:(original&&l===original)?2:3;
 const rows=(Array.isArray(posters)?posters:[]).filter(x=>x&&typeof x.file_path==="string"
   &&/^\/[\w.\-]+$/.test(x.file_path)&&!UI_SCREENSHOT_ART_RE.test(x.file_path)
   &&(x.width||0)>=342&&(x.height||0)>0)
  .map(x=>{ const ratio=(x.aspect_ratio>0?x.aspect_ratio:x.width/x.height);
    return {...x,ratio,band:tmdbPosterBand(ratio),
      addedAt:Number(addedAt[x.file_path])>0?Number(addedAt[x.file_path]):0}; });
 if(!rows.length) return null;
 const quality=x=>(x.width>=1000&&x.height>=1500)?0:(x.width>=500&&x.height>=750)?1:2;
 rows.sort((a,b)=>{
  const fa=a.band<=0.012?0:1, fb=b.band<=0.012?0:1;
  if(fa!==fb) return fa-fb;                       /* true 2:3 first */
  if(fa===0&&langRank(a.iso_639_1)!==langRank(b.iso_639_1))
    return langRank(a.iso_639_1)-langRank(b.iso_639_1); /* English, textless, original */
  if(quality(a)!==quality(b)) return quality(a)-quality(b);
  if(fa===0&&a.addedAt!==b.addedAt){
   const trusted=x=>(primaryPath&&x.file_path===primaryPath)||(x.vote_count||0)>=5;
   if(trusted(a)!==trusted(b)) return trusted(a)?-1:1; /* uncorroborated upload never demotes corroborated art */
   return b.addedAt-a.addedAt; /* latest official, equally corroborated */
  }
  /* No recency evidence: famous poster before merely larger art
     (primary poster_path, then meaningful community vote).
     v358 (One Piece 1999): a low-rated primary (minimal season
     art, 4.57/14 votes) must not block a strongly endorsed famous
     full poster — challenger needs >=20 votes and >=2 points
     higher average while primary averages under 5.5. */
  const pa=primaryPath&&a.file_path===primaryPath?0:1, pb=primaryPath&&b.file_path===primaryPath?0:1;
  if(pa!==pb){
    const prim=pa===0?a:b, chal=pa===0?b:a;
    if((prim.vote_count||0)>=5&&(prim.vote_average||0)<5.5
      &&(chal.vote_count||0)>=20
      &&(chal.vote_average||0)>=(prim.vote_average||0)+2)
      return pa===0?1:-1;
    return pa-pb;
  }
  const va=(a.vote_count||0)>=5?(a.vote_average||0):0, vb=(b.vote_count||0)>=5?(b.vote_average||0):0;
  if(vb!==va) return vb-va;
  if((b.width||0)!==(a.width||0)) return (b.width||0)-(a.width||0);
  if((b.vote_count||0)!==(a.vote_count||0)) return (b.vote_count||0)-(a.vote_count||0);
  if(langRank(a.iso_639_1)!==langRank(b.iso_639_1)) return langRank(a.iso_639_1)-langRank(b.iso_639_1);
  return (a.band-b.band); });
 return rows[0];
}
let tmdbAuthMode=null; /* remembered per isolate: one auth probe, not two per call */
export function cleanTmdbKey(raw){
 /* A secret pasted/typed by hand can carry quotes, a Bearer
    prefix, or stray whitespace/newlines inside the value; none
    of those are part of either TMDB credential. */
 return String(raw||"").trim().replace(/^["']|["']$/g,"")
   .replace(/^Bearer\s+/i,"").replace(/^["']|["']$/g,"").replace(/\s+/g,"");
}
async function tmdbJson(path,env){
 const key=cleanTmdbKey(env?.TMDB_API_KEY); if(!key) return null;
 /* Secret may hold the v3 API Key (api_key query) or the v4 Read
    Access Token (Bearer JWT). Live 2026-12-28: /find returned
    401 while title search swallowed it as tmdb-not-found, so the
    stored credential was being presented the wrong way (or with
    paste noise). Try the shape-implied mode first, then the
    other mode once on 401/403, and remember what worked. A real
    bad key still fails honestly as tmdb-http-401. */
 const jwt=key.split(".").length===3&&key.length>80;
 const modes=tmdbAuthMode?[tmdbAuthMode,tmdbAuthMode==="bearer"?"query":"bearer"]
   :(jwt?["bearer","query"]:["query","bearer"]);
 let lastErr=null;
 for(const mode of modes){
  const sep=path.includes("?")?"&":"?";
  const url=mode==="bearer"?`https://api.themoviedb.org/3${path}`
    :`https://api.themoviedb.org/3${path}${sep}api_key=${encodeURIComponent(key)}`;
  const res=await fetchTimeout(url,
    {headers:{"User-Agent":UA,Accept:"application/json",
      ...(mode==="bearer"?{Authorization:`Bearer ${key}`}:{})}},8000);
  if(res.ok){ tmdbAuthMode=mode; return res.json(); }
  lastErr=Object.assign(new Error("TMDB HTTP "+res.status),{status:res.status});
  if(res.status!==401&&res.status!==403) throw lastErr;
 }
 throw lastErr;
}
async function tmdbPoster(title,year,type,identity,env,names){
 const base={ok:true,source:"tmdb-poster",title,year:year||null,poster:null,ext:{}};
 if(!env?.TMDB_API_KEY) return {...base,complete:false,partial:true,needsKey:true,
   failedSources:["tmdb-no-key"]};
 const want=/^(tv|series|episode|show)$/i.test(type||"")?"tv":type==="anime"?"anime":"movie";
 const wantAnim=typeof identity?.anim==="boolean"?identity.anim:(want==="anime"?true:null);
 const tt=/^tt\d+$/.test(String(identity?.imdbId||identity?.id||""))
   ?String(identity.imdbId||identity.id):null;
 const candYear=x=>Number(String(x?.release_date||x?.first_air_date||"").slice(0,4))||null;
 const candNames=x=>[x?.title,x?.name,x?.original_title,x?.original_name].filter(Boolean);
 let pool=[],poolFromFind=false;
 const searchPool=async()=>{
  const kinds=want==="anime"?["movie","tv"]:[want];
  const accepted=new Set((names?.length?names:[title]).map(n=>normU(n)));
  const queries=[...new Set([title,...(names||[])].filter(Boolean))];
  const lists=await Promise.all(kinds.map(async k=>{
   const strict=rows=>(rows||[]).map(x=>({...x,_kind:k}))
     .filter(x=>candNames(x).some(n=>accepted.has(normU(n))))
     .filter(x=>{ const y=candYear(x); return !year||!y||Math.abs(y-year)<=1; });
   for(const qname of queries){
    /* Year-filtered search first; TMDB primary_release_year is
       the primary release, so a festival/premiere year can hide
       the exact work — retry unfiltered and keep the strict
       exact-name + year±1 gate locally. Auth/HTTP errors are
       NEVER swallowed here: a 401 read as tmdb-not-found hid
       the real fault on Ahmad's phone (2026-12-28). */
    const yq=year?(k==="movie"?`&primary_release_year=${year}`:`&first_air_date_year=${year}`):"";
    let j=await tmdbJson(`/search/${k}?query=${encodeURIComponent(qname)}${yq}&language=en-US&include_adult=false`,env);
    let hits=strict(j?.results);
    if(!hits.length&&yq){
     j=await tmdbJson(`/search/${k}?query=${encodeURIComponent(qname)}&language=en-US&include_adult=false`,env);
     hits=strict(j?.results);
    }
    if(hits.length) return hits;
   }
   return [];
  }));
  return [...new Map(lists.flat().map(x=>[x._kind+":"+x.id,x])).values()];
 };
 if(tt){
  const found=await tmdbJson(`/find/${tt}?external_source=imdb_id&language=en-US`,env);
  const movies=(found?.movie_results||[]).map(x=>({...x,_kind:"movie"}));
  const tvs=(found?.tv_results||[]).map(x=>({...x,_kind:"tv"}));
  pool=want==="movie"?movies:want==="tv"?tvs:[...movies,...tvs];
  /* v381: /find by IMDb id IS identity proof and wins caller
     year outright. Filtering it by a poisoned 1941 year emptied
     the exact upcoming work and fell back to same-name search. */
  if(!pool.length) pool=[...movies,...tvs];
  poolFromFind=pool.length>0;
  if(!pool.length) pool=await searchPool();
 }else pool=await searchPool();
 const exact=year&&!poolFromFind?pool.filter(x=>candYear(x)===year):pool;
 let finalPool=exact.length?exact:pool;
 /* Same-name/same-year ambiguity is resolved by IDENTITY, never
    by search order or popularity (Bad Day 2026: Netflix feature
    vs BAD DAY! cartoon short). Punctuation-exact title and
    animation-ness are already in the search rows; IMDb id,
    director, runtime and release date are proven from candidate
    details (external_ids+credits) fetched ONLY when the pool is
    ambiguous. A candidate whose proven id/director/runtime/
    animation-ness contradicts the work is eliminated; unknown
    fields prove nothing. No unique proven winner = no art. */
 const punctKey=v=>String(v||"").toLowerCase().normalize("NFKD")
   .replace(/[\u0300-\u036f\u064b-\u0652]/g,"").replace(/\s+/g," ").trim();
 const exactPunct=x=>candNames(x).some(n=>punctKey(n)===punctKey(title)
   ||(names||[]).some(a=>punctKey(n)===punctKey(a)));
 const candAnim=x=>Array.isArray(x?.genre_ids)?x.genre_ids.includes(16)
   :Array.isArray(x?.genres)?x.genres.some(g=>g?.id===16||/^animation$/i.test(g?.name||"")):null;
 const clueDirectors=String(identity?.director||"").split(/[|;]/).map(v=>normU(v)).filter(Boolean);
 const clueRuntime=Number(identity?.runtime)>0?Number(identity.runtime):null;
 const clueDate=/^\d{4}-\d{2}-\d{2}$/.test(String(identity?.date||""))?identity.date:null;
 const hasClues=!!(tt||clueDirectors.length||clueRuntime||clueDate||wantAnim!=null);
 if(finalPool.length>1){
  const punct=finalPool.filter(exactPunct);
  if(punct.length===1&&!hasClues) finalPool=punct;
 }
 if(finalPool.length>1&&wantAnim!=null){
  const byAnim=finalPool.filter(x=>candAnim(x)===wantAnim);
  if(byAnim.length) finalPool=byAnim;
 }
 if(finalPool.length>1||(finalPool.length===1&&!poolFromFind&&(tt||clueDirectors.length))){
  const dateMs=v=>{ const t=Date.parse(String(v||"")+"T00:00:00Z"); return Number.isFinite(t)?t:null; };
  const clueMs=dateMs(clueDate);
  const ranked=[...finalPool].sort((a,b)=>
    (exactPunct(b)-exactPunct(a))
    ||((clueMs!=null&&dateMs(a.release_date||a.first_air_date)!=null
      ?Math.abs(dateMs(a.release_date||a.first_air_date)-clueMs):Infinity)
     -(clueMs!=null&&dateMs(b.release_date||b.first_air_date)!=null
      ?Math.abs(dateMs(b.release_date||b.first_air_date)-clueMs):Infinity)));
  const fetched=ranked.slice(0,8), unfetched=ranked.length-fetched.length;
  const detailed=await mapLimit(fetched,4,async x=>{
   try{
    const d=await tmdbJson(`/${x._kind}/${x.id}?append_to_response=external_ids,credits&language=en-US`,env);
    return {...x,...d,_kind:x._kind,genre_ids:x.genre_ids||(d.genres||[]).map(g=>g.id)};
   }catch(e){
    if(e?.status===401||e?.status===403) throw e;
    return {...x,_detailError:true};
   }});
  const scored=detailed.map(x=>{
   let score=0,hard=false,strong=false;
   const candImdb=x.imdb_id||x.external_ids?.imdb_id||null;
   if(tt&&candImdb){ if(candImdb===tt){ score+=100; strong=true; } else hard=true; }
   const directors=[...(x.credits?.crew||[]).filter(c=>c?.job==="Director").map(c=>c.name),
     ...(x.created_by||[]).map(c=>c.name)].filter(Boolean);
   if(clueDirectors.length&&directors.length){
    if(directors.some(n=>clueDirectors.includes(normU(n)))){ score+=40; strong=true; }
    else hard=true;
   }
   const runtimes=[x.runtime,...(Array.isArray(x.episode_run_time)?x.episode_run_time:[])]
     .map(Number).filter(v=>v>0);
   if(clueRuntime&&runtimes.length){
    if(runtimes.some(v=>Math.abs(v-clueRuntime)<=Math.max(10,clueRuntime*0.15))) score+=25;
    else hard=true;
   }
   const candMs=dateMs(x.release_date||x.first_air_date);
   if(clueMs!=null&&candMs!=null){
    const days=Math.abs(candMs-clueMs)/864e5;
    score+=days<=2?30:days<=31?20:days<=92?8:days>366?-20:0;
   }
   if(exactPunct(x)) score+=15;
   if(year&&!poolFromFind&&candYear(x)===year) score+=10;
   if(want!=="anime"&&x._kind===want) score+=5;
   const anim=candAnim(x);
   if(wantAnim!=null&&anim!=null){ if(anim===wantAnim) score+=15; else hard=true; }
   return {x,score,hard,strong,candImdb};
  }).filter(r=>!r.hard).sort((a,b)=>b.score-a.score);
  const winner=scored[0], runner=scored[1];
  if(winner&&(scored.length===1
    ||((winner.strong||winner.score>=30)&&winner.score-(runner?.score??-Infinity)>=15
      &&(!unfetched||winner.strong))))
   finalPool=[{...winner.x,_candImdb:winner.candImdb}];
  else finalPool=scored.map(r=>r.x);
 }
 if(finalPool.length!==1) return {...base,complete:false,partial:true,
   failedSources:[finalPool.length>1?"tmdb-ambiguous":"tmdb-not-found"],ambiguous:finalPool.length>1,
   candidateCount:finalPool.length,ext:tt?{imdb:tt}:{}};
 const work=finalPool[0];
 const provenImdb=tt||work._candImdb||work.imdb_id||work.external_ids?.imdb_id||null;
 const langs=[...new Set(["en","null",work.original_language].filter(Boolean))].join(",");
 const imgs=await tmdbJson(`/${work._kind}/${work.id}/images?include_image_language=${langs}`,env);
 /* Recency evidence only when a choice exists: the proven
    work's own changes feed (14-day window). Failure or an empty
    feed changes nothing — primary/voted fallback stands. */
 let addedAt={};
 const eligible=(imgs?.posters||[]).filter(x=>x?.file_path&&(x.width||0)>=342
   &&tmdbPosterBand(x.aspect_ratio>0?x.aspect_ratio:x.width/x.height)<=0.012);
 if(eligible.length>1){
  try{ addedAt=parseTmdbPosterChanges(
    await tmdbJson(`/${work._kind}/${work.id}/changes`,env)); }catch{ addedAt={}; }
 }
 const pick=pickTmdbPoster(imgs?.posters,work.poster_path||null,
   {addedAt,originalLanguage:work.original_language||null});
 if(!pick) return {...base,complete:false,partial:true,failedSources:["tmdb-no-poster"],
   ext:{...(provenImdb?{imdb:provenImdb}:{}),tmdb:work.id}};
 return {...base,complete:pick.band<=0.012,partial:pick.band>0.012,
   failedSources:pick.band<=0.012?[]:["tmdb-barred"],
   poster:`https://image.tmdb.org/t/p/original${pick.file_path}`,
   ratio:pick.ratio,band:pick.band,width:pick.width,height:pick.height,
   language:pick.iso_639_1||null,voteAverage:pick.vote_average||0,voteCount:pick.vote_count||0,
   posterAddedAt:pick.addedAt||null,
   ext:{...(provenImdb?{imdb:provenImdb}:{}),tmdb:work.id}};
}

/* v369 obscure person works (Zvyagintsev early Russian titles):
   Wikidata image P18 for the entity whose IMDb ID claim P345 is
   EXACTLY this work — identity by ID, never title resemblance.
   Commons file only; print-cover/UI guards still apply caller-side. */
export function parseWikidataPoster(entity,imdbId){
  const claims=entity?.claims||{};
  const ids=(claims.P345||[]).map(c=>c?.mainsnak?.datavalue?.value).filter(Boolean);
  if(!ids.includes(imdbId)) return null;
  const file=(claims.P18||[]).map(c=>c?.mainsnak?.datavalue?.value).filter(Boolean)[0];
  if(!file||!/^[^\s]+\.(?:jpe?g|png|webp)$/i.test(file)) return null;
  return "https://commons.wikimedia.org/wiki/Special:FilePath/"+encodeURIComponent(file)+"?width=1000";
}
async function wikidataPosterByImdb(imdbId){
  if(!/^tt\d+$/.test(String(imdbId||""))) return null;
  try{
    const search=await fetchTimeout("https://www.wikidata.org/w/api.php?action=query&list=search&srsearch="
      +encodeURIComponent("haswbstatement:P345="+imdbId)+"&srlimit=3&format=json",
      {headers:{"User-Agent":"MMZ/1.0 (movie app; poster identity lookup)"}},6000);
    if(!search.ok) return null;
    const hits=(await search.json().catch(()=>null))?.query?.search||[];
    for(const hit of hits){
      if(!/^Q\d+$/.test(hit?.title||"")) continue;
      const res=await fetchTimeout("https://www.wikidata.org/wiki/Special:EntityData/"+hit.title+".json",
        {headers:{"User-Agent":"MMZ/1.0 (movie app; poster identity lookup)"}},6000);
      if(!res.ok) continue;
      const entity=(await res.json().catch(()=>null))?.entities?.[hit.title];
      const poster=parseWikidataPoster(entity,imdbId);
      if(poster) return poster;
    }
  }catch{}
  return null;
}
async function posterLookupChain(title,year,type,source,identity){
 let anilistFailed=false;
 /* settled = the search actually completed (poster found, or
    honestly none); only ambiguity / AniList failure / a thrown
    lookup is unsettled. Blur proof needs settled, not a poster:
    a chain with no poster used to read partial forever, so blur
    could never be proven and barred art stayed navy. */
 const done=(obj)=>({complete:!!obj.poster&&!anilistFailed,partial:!obj.poster||anilistFailed,
   settled:obj.settled!==false&&!obj.ambiguous&&!anilistFailed,
   failedSources:[...(obj.poster?[]:["poster"]),...(anilistFailed?["anilist"]:[])],...obj,
   ...(anilistFailed?{complete:false,partial:true,settled:false,
     failedSources:[...(obj.failedSources||(obj.poster?[]:["poster"])),"anilist"]}:{})});
 if(source==="letterboxd"){
  const lb=await letterboxdPoster(title,year,identity).catch(()=>null);
  return done(lb?.poster?lb:{ok:true,source:"letterboxd-poster",title,year:year||null,poster:null,ext:{}});
 }
 const want=/^(tv|series|episode)$/i.test(type||"")?"series":type;
 const names=[...new Set([title,identity?.alt,identity?.originalTitle,...(identity?.akaTitles||[]),...(POSTER_ALIASES[normT(title)]||[]),...(POSTER_ALIASES[normU(title)]||[])].filter(Boolean))];
 const accepted=new Set(names.map(n=>normU(n)));
 let matchedNoImage=null;
 const tt=/^tt\d+$/.test(String(identity?.imdbId||identity?.id||""))
   ?String(identity.imdbId||identity.id):null;
 /* Alternate-art chain for ONE proven work (or no proven work):
    ext is only ever the proven IMDb id, never a search neighbour. */
 const alternateChain=async()=>{
  const ov=POSTER_OVERRIDES[normT(title)];
  if(ov&&(matchedNoImage||!tt)) return done({ok:true,source:"official-key-art",title,year:year||null,poster:ov,
    ext:matchedNoImage?.id?{imdb:matchedNoImage.id}:{}});
  const kind=matchedNoImage?.kind||(want==="anime"?"series":want);
  const allNames=[...new Set([...names,matchedNoImage?.orig,matchedNoImage?.title].filter(Boolean))];
  const altYear=matchedNoImage?matchedNoImage.year:year;
  const wd=await wikidataPosterByImdb(matchedNoImage?.id||tt).catch(()=>null);
  if(wd&&!isPrintCover(wd)&&!isUiScreenshotArt(wd)) return done({ok:true,source:"wikidata-poster",title,year:year||null,poster:wd,
    ext:{imdb:matchedNoImage?.id||tt}});
  const wk=await wikiDisplayPoster(allNames,altYear,kind).catch(()=>null);
  if(wk&&!isPrintCover(wk)&&!isUiScreenshotArt(wk)) return done({ok:true,source:"wikipedia-poster",title,year:year||null,poster:wk,
    ext:matchedNoImage?.id?{imdb:matchedNoImage.id}:{}});
  if(kind==="movie"){
   const en=await englishPoster(title,altYear,type).catch(()=>null);
   if(en&&!isPrintCover(en)&&!isUiScreenshotArt(en)) return done({ok:true,source:"itunes-us-poster",title,year:altYear||null,poster:en,
     ext:matchedNoImage?.id?{imdb:matchedNoImage.id}:{}});
  }else{
   for(const n of allNames){ try{
     const r=await fetchTimeout("https://api.tvmaze.com/singlesearch/shows?q="+encodeURIComponent(n),
       {headers:{"User-Agent":"MMZ/1.0"}},6000);
     if(!r.ok) continue; const j=await r.json();
     if(normU(j.name||"")!==normU(n)) continue;
     if(want==="anime"&&!(j.genres||[]).some(g=>/anime|animation/i.test(g))) continue;
     const y=Number(String(j.premiered||"").slice(0,4))||null;
     if(altYear&&(!y||Math.abs(y-altYear)>1)) continue;
     const u=j.image?.original||j.image?.medium;
     if(u) return done({ok:true,source:"tvmaze-poster",title,year:year||null,poster:u,
       ext:matchedNoImage?.id?{imdb:matchedNoImage.id}:{}});
   }catch{} }
  }
  return done({ok:true,source:"imdb-poster",title,year:year||null,poster:null,
    ext:matchedNoImage?.id?{imdb:matchedNoImage.id}:{}});
 };
 const fromEntity=async(e)=>{
  const kind=normalizeTitleType(e.titleType?.id);
  const entityYear=identityPayloadYear(e);
  const entityStage=stageOf(e);
  if(!e.primaryImage?.url||isPrintCover(e.primaryImage.url)||isUiScreenshotArt(e.primaryImage.url)){
    matchedNoImage={id:e.id||null,kind,orig:e.originalTitleText?.text||null,title:e.titleText?.text||null,year:entityYear,stage:entityStage};
    return alternateChain();
  }
  const orig=e.originalTitleText?.text;
  if(want!=="anime"&&orig&&normU(orig)!==normU(title)&&/^[A-Za-z]/.test(title)){
    const en=await englishPoster(title,entityYear,type).catch(()=>null);
    if(en&&!isPrintCover(en)&&!isUiScreenshotArt(en)) return done({ok:true,source:"itunes-us-poster",title,year:entityYear||null,poster:en,ext:e.id?{imdb:e.id}:{}});
    const wk=await wikiDisplayPoster([...new Set([title,orig])],entityYear,kind).catch(()=>null);
    if(wk&&!isPrintCover(wk)&&!isUiScreenshotArt(wk)) return done({ok:true,source:"wikipedia-poster",title,year:year||null,poster:wk,ext:e.id?{imdb:e.id}:{}});
  }
  return done({ok:true,source:"imdb-poster",title,year:year||null,poster:e.primaryImage.url,ext:e.id?{imdb:e.id}:{}});
 };
 try{
  if(want==="anime"){
   for(const n of names){ try{ const ani=await anilistPoster(n,year); if(ani) return done(ani); }
     catch{ anilistFailed=true; } }
  }
  /* Identity-first: a supplied tt id is fetched and verified as
     that exact work. A same-title/year neighbour is never returned
     and its id never poisons ext, even on upstream failure. */
  if(tt){
   let t=null;
   try{
     const data=await graphql(
       "query($id:ID!){title(id:$id){id titleText{text} originalTitleText{text} releaseYear{year} releaseDate{day month year} productionStatus{currentProductionStage{text}} titleType{id} titleGenres{genres{genre{text}}} primaryImage{url}}}",
       {id:tt},"US",10000);
     t=data?.title||null;
   }catch{ t=null; }
   if(!t||t.id!==tt) return done({ok:true,source:"imdb-poster",title,year:year||null,
     poster:null,ext:{imdb:tt}});
   return fromEntity(t);
  }
  const search=async(term)=>{
   const data=await graphql(
    "query($s:String!){mainSearch(first:20,options:{searchTerm:$s,type:TITLE}){edges{node{entity{... on Title{id titleText{text} originalTitleText{text} releaseYear{year} titleType{id} titleGenres{genres{genre{text}}} primaryImage{url}}}}}}}",
    {s:term},"US",10000);
   return (data?.mainSearch?.edges||[]).map(e=>e?.node?.entity).filter(Boolean).filter(e=>{
    const cand=[e.titleText?.text,e.originalTitleText?.text].filter(Boolean);
    if(!cand.some(n=>accepted.has(normU(n)))) return false;
    const y=e.releaseYear?.year;
    if(year&&(!y||Math.abs(y-year)>1)) return false;
    const kind=normalizeTitleType(e.titleType?.id);
    if(kind!=="movie"&&kind!=="series") return false;
    if(!kindOk(kind,want)) return false;
    if(want==="anime"&&!(e.titleGenres?.genres||[]).some(g=>g?.genre?.text==="Animation")) return false;
    return true;
   });
  };
  const collect=async(terms)=>{
   const lists=await Promise.all(terms.map(t=>search(t).catch(()=>[])));
   return [...new Map(lists.flat().map(e=>[e.id,e])).values()];
  };
  const decide=async(cands)=>{
   if(!cands.length) return null;
   const exact=year?cands.filter(e=>e.releaseYear?.year===year):cands;
   const pool=exact.length?exact:cands;
   if(pool.length>1) return done({ok:true,source:"imdb-poster",title,year:year||null,
     poster:null,ext:{},ambiguous:true});
   return fromEntity(pool[0]);
  };
  const terms=[...new Set([...names,...(year?names.map(n=>n+" "+year):[])])];
  const hit=await decide(await collect(terms));
  if(hit) return hit;
  const [romanized,alt]=await Promise.all([wikiRomanized(title,year,type),altTitle(title,year,type)]);
  for(const extra of [romanized,alt]){
   if(!extra||accepted.has(normU(extra))) continue;
   accepted.add(normU(extra));
   const hit2=await decide(await collect([extra]));
   if(hit2) return hit2;
  }
  return alternateChain();
 }catch{}
 return done({ok:true,source:"imdb-poster",title,year:year||null,poster:null,settled:false,
   ext:tt?{imdb:tt}:matchedNoImage?.id?{imdb:matchedNoImage.id}:{}});
}

/* 2026-12-28 SIMPLIFY (Ahmad: instant, no oscillation): ONE
   server decision. /poster runs TMDB all-variants, Letterboxd
   (film) and the identity-guarded chain IN PARALLEL and returns
   the final poster + band + blur proof. Client makes ONE call,
   paints known art instantly, swaps atomically once. Blur is
   proven only when every source settled, TMDB was tried and did
   not fail, and no frame-true variant exists anywhere. */
export function pickServerPoster({tmdb,letterboxd,chain}={}){
 const frameTrue=x=>x?.poster&&x.band!=null&&x.band<=0.012;
 if(frameTrue(tmdb)) return {...tmdb,blur:false};
 if(letterboxd?.poster) return {...letterboxd,band:0,blur:false};
 if(tmdb?.poster&&(tmdb.band==null||!chain?.poster)) return {...tmdb,blur:false};
 if(chain?.poster) return {...chain,blur:false};
 if(tmdb?.poster) return {...tmdb,blur:false};
 return chain||tmdb||letterboxd||null;
}
/* Blur is proven ONLY when every guarded source settled without
   failure and none holds a frame-true variant. A failed/ambiguous
   TMDB, an unsettled Letterboxd, or a partial chain can never seal
   blur (Bad Day/Ted Lasso/Jumanji all have full TMDB variants). */
export function posterBlurProven({tmdb,letterboxd,chain,pick,isFilm}={}){
 if(!pick?.poster||letterboxd?.poster) return false;
 if(pick.band!=null&&pick.band>0.45) return false; /* landscape still, never poster blur */
 if(tmdb?.poster&&tmdb.band!=null&&tmdb.band<=0.012) return false;
 const tmdbFailed=(tmdb?.failedSources||[]).some(f=>/^tmdb-(ambiguous|http|no-key|not-found|timeout)/.test(f));
 if(tmdbFailed||!chain||chain.settled===false) return false;
 if(chain.partial&&!(chain.settled
   &&(chain.failedSources||[]).every(f=>f==="poster"))) return false;
 if((chain.failedSources||[]).some(f=>f!=="poster")) return false;
 if(isFilm&&letterboxd?.settled!==true) return false;
 return tmdb?.poster?tmdb.band>0.012
  :(tmdb?.failedSources||[]).some(f=>f==="tmdb-no-poster"||f==="tmdb-barred");
}

/* ===== Poster shadow mode (2026-12-29, Ahmad approved direction) =====
   Category-split primaries, ONE proposed server decision, compared
   with the current pick and NEVER painted by this code:
   - global film/series/animation: TMDB primary;
   - Arabic: elCinema primary by exact elCinema identity, TMDB fallback;
   - anime: AniList/MyAnimeList identity, proven TMDB 2:3 preferred,
     otherwise the AniList cover as blur.
   Ahmad 2026-12-29: «الكامل يكسب دايمًا» — a proven frame-true
   2:3 candidate from ANY identity-guarded source beats every
   barred/unmeasured primary; category priority only breaks ties
   among frame-true candidates (measured before assumed). elCinema
   art is measured from the image file itself, never assumed.
   Fallbacks are server-side evidence only. A future client gate may
   paint decided/blur, keep placeholder on undecided, and seal none
   only after every relevant source settled. Shadow mode itself is
   gated by MMZ_POSTER_SHADOW=1 plus an explicit shadow=1 request;
   the shipped client sends neither, so visible behaviour is unchanged. */
export const POSTER_SHADOW_EPOCH="poster-shadow-v3-mal";
const ARABIC_COUNTRIES=new Set(["EG","SA","AE","KW","QA","MA","DZ","TN","LY","SD","IQ","SY","LB","JO","PS","YE","OM","BH","MR"]);
export function posterShadowCategory({type,category,lang,country,title,alt,elcinema,anilist,mal}={}){
 const explicit=String(category||"").toLowerCase();
 if(["global","arabic","anime"].includes(explicit)) return explicit;
 if(type==="anime"||anilist||mal) return "anime";
 if(elcinema||String(lang||"").toLowerCase()==="ar"
   ||ARABIC_COUNTRIES.has(String(country||"").toUpperCase())
   ||/[\u0600-\u06FF]/.test(String(title||"")+" "+String(alt||""))) return "arabic";
 return "global";
}
export function canonicalPosterUrl(url){
 let u=String(url||"").trim(); if(!u) return null;
 try{ const m=u.match(/\/poster-img\?u=([^&]+)/); if(m) u=decodeURIComponent(m[1]); }catch{}
 try{
   const x=new URL(u);
   x.hash="";
   for(const k of [...x.searchParams.keys()])
     if(/^(v|version|cache|cb|_)$/i.test(k)) x.searchParams.delete(k);
   /* TMDB size segment is presentation, not a different poster. */
   x.pathname=x.pathname.replace(/\/t\/p\/(?:original|w\d+)\//,"/t/p/original/");
   return x.toString();
 }catch{ return u; }
}
function shadowCandidate(x,fallbackSource){
 if(!x||typeof x!=="object") return null;
 const rawSource=x.source||fallbackSource||null;
 const source=typeof rawSource==="string"
   ?rawSource.replace(/-poster$/,""):rawSource;
 return {poster:x.poster||null,source,
   band:x.band!=null?x.band:(source==="letterboxd"&&x.poster?0:null),
   bandAssumed:source==="letterboxd"&&x.poster&&x.band==null,
   blur:!!x.blur,width:x.width||null,height:x.height||null,
   ratio:x.ratio||(x.width&&x.height?x.width/x.height:null),
   measured:!!x.measured,
   settled:x.settled,ambiguous:!!x.ambiguous,complete:x.complete,partial:x.partial,
   failedSources:[...(x.failedSources||[])],ext:{...(x.ext||{})},
   identityProof:x.identityProof||null};
}
function shadowProof(c){
 if(!c) return null;
 if(c.identityProof) return c.identityProof;
 const e=c.ext||{};
 if(c.source==="elcinema"&&e.elcinema) return "elcinema:"+e.elcinema;
 if(c.source==="mal"&&e.mal) return "mal:"+e.mal;
 if(c.source==="anilist"&&(e.anilist||e.mal))
   return [e.anilist?"anilist:"+e.anilist:null,e.mal?"mal:"+e.mal:null].filter(Boolean).join("+");
 if(c.source==="tmdb"&&e.tmdb) return "tmdb:"+e.tmdb+(e.imdb?"+imdb:"+e.imdb:"");
 if(c.source==="letterboxd"&&e.letterboxd) return "letterboxd:"+e.letterboxd;
 if(e.imdb) return "imdb:"+e.imdb;
 return c.source?c.source+"-identity-guarded":null;
}
export function buildPosterShadowDecision({category,tmdb,letterboxd,chain,elcinema,anilist,mal,current,isFilm=true,now=Date.now()}={}){
 const cat=["global","arabic","anime"].includes(category)?category:"global";
 const T=shadowCandidate(tmdb,"tmdb"), L=shadowCandidate(letterboxd,"letterboxd"),
   C=shadowCandidate(chain,"chain"), E=shadowCandidate(elcinema,"elcinema"),
   A=shadowCandidate(anilist,"anilist"), M=shadowCandidate(mal,"mal"),
   cur=shadowCandidate(current,"current");
 const frameTrue=c=>!!c?.poster&&c.band!=null&&c.band<=0.012;
 const tmdbHardFail=(T?.failedSources||[]).some(f=>/^tmdb-(http|no-key|timeout)/.test(f));
 const tmdbSettledMiss=(T?.failedSources||[]).some(f=>/^tmdb-(ambiguous|not-found|no-poster|barred)/.test(f));
 const letterboxdSettled=!isFilm||!L||L.settled===true||!!L.poster;
 const chainSettled=!C||C.settled!==false;
 const extraSettled=cat==="arabic"?!E||E.settled!==false
   :cat==="anime"?!M||M.settled!==false:true;
 const allSettled=chainSettled&&letterboxdSettled&&extraSettled&&!tmdbHardFail;
 const primarySource=cat==="arabic"?"elcinema":cat==="anime"?"mal-identity+tmdb-2:3":"tmdb";
 const failed=[...new Set([T,L,C,E,A,M].flatMap(c=>c?.failedSources||[]))];
 const make=(state,candidate,reason,retryMs=null)=>({
   epoch:POSTER_SHADOW_EPOCH,category:cat,primarySource,state,
   poster:candidate?.poster||null,source:candidate?.source||null,
   band:candidate?.band??null,bandAssumed:!!candidate?.bandAssumed,
   width:candidate?.width||null,height:candidate?.height||null,
   ratio:candidate?.ratio||null,measured:!!candidate?.measured,
   blur:state==="blur",paintable:state==="decided"||state==="blur",
   sealable:state!=="undecided",identityProof:shadowProof(candidate),
   ext:{...(candidate?.ext||{})},reason,failedSources:failed,
   retryAt:retryMs==null?null:new Date(now+retryMs).toISOString(),
 });
 /* «الكامل يكسب دايمًا» (Ahmad 2026-12-29): category priority is
    only a tie-break among proven frame-true candidates. A barred
    or unmeasured primary (elCinema og art measured 320x398,
    ratio 0.804, for ليلة باظت خالص) never demotes a full 2:3
    poster from another identity-guarded source to blur. */
 const priority=cat==="arabic"?[E,T,L,C]
   :cat==="anime"?[T,M,A,C,L]:[T,L,C];
 const fullPool=priority.filter(frameTrue)
   .sort((a,b)=>(a.bandAssumed?1:0)-(b.bandAssumed?1:0)
     ||priority.indexOf(a)-priority.indexOf(b));
 const blurPriority=cat==="arabic"?[E,T,L,C]
   :cat==="anime"?[M,A,T,C,L]:[C,T,L];
 const blurCandidate=blurPriority.find(c=>c?.poster)||null;
 let decision=null;
 if(fullPool.length){
   const winner=fullPool[0];
   decision=make("decided",winner,winner.source+"-frame-true-full-wins");
 }else if(blurCandidate&&tmdbHardFail){
   /* A hard TMDB failure might still hold the full poster; never
      seal blur over it. Hold the best candidate undecided. */
   decision=make("undecided",blurCandidate,
     "candidate-held-full-source-unsettled",5*60e3);
 }else if(blurCandidate&&allSettled){
   decision=make("blur",blurCandidate,
     blurCandidate.source+"-no-frame-true-anywhere",30*864e5);
 }else if(blurCandidate){
   decision=make("undecided",blurCandidate,
     "candidate-held-source-unsettled",5*60e3);
 }else if(allSettled&&(tmdbSettledMiss||T?.poster||!T)){
   decision=make("none",null,"all-sources-settled-no-poster",7*864e5);
 }else{
   decision=make("undecided",null,"source-unsettled-no-poster",5*60e3);
 }
 const samePoster=!!decision.poster&&!!cur?.poster
   &&canonicalPosterUrl(decision.poster)===canonicalPosterUrl(cur.poster);
 const verdict=decision.state==="undecided"&&cur?.poster?"shadow-undecided-current-poster"
   :samePoster?"same-poster"
   :!decision.poster&&!cur?.poster?(decision.state==="none"?"both-none":"shadow-undecided-current-none")
   :decision.poster&&!cur?.poster?"shadow-poster-current-none"
   :!decision.poster&&cur?.poster?"shadow-none-current-poster"
   :frameTrue(decision)&&!frameTrue(cur)?"shadow-frame-true-current-not"
   :!frameTrue(decision)&&frameTrue(cur)?"shadow-not-frame-true-current-frame-true"
   :"different-poster";
 decision.comparison={verdict,samePoster,
   currentPoster:cur?.poster||null,currentSource:cur?.source||null,
   currentBand:cur?.band??null,currentBlur:!!cur?.blur};
 return decision;
}

/* Measure a poster from the image file header itself (JPEG/PNG/
   GIF/WebP/BMP/AVIF-ispe). File ratio only: embedded bars inside
   a 2:3 file still need pixel-content measurement, so a measured
   ratio can prove barred, and frame-true file ratio is the same
   proof TMDB variant metadata gives. */
export function parseImageDimensions(bytes){
 const b=bytes instanceof Uint8Array?bytes:new Uint8Array(bytes||[]);
 const u16le=o=>b[o]|(b[o+1]<<8), u16be=o=>(b[o]<<8)|b[o+1];
 const u32be=o=>((b[o]<<24)|(b[o+1]<<16)|(b[o+2]<<8)|b[o+3])>>>0;
 const u32le=o=>(b[o]|(b[o+1]<<8)|(b[o+2]<<16)|(b[o+3]<<24))>>>0;
 const ascii=(o,n)=>String.fromCharCode(...b.subarray(o,o+n));
 const ok=(width,height,format)=>width>0&&height>0?{width,height,format}:null;
 if(b.length>=24&&b[0]===0x89&&ascii(1,3)==="PNG")
   return ok(u32be(16),u32be(20),"png");
 if(b.length>=10&&ascii(0,3)==="GIF")
   return ok(u16le(6),u16le(8),"gif");
 if(b.length>=26&&ascii(0,2)==="BM")
   return ok(Math.abs(u32le(18)|0),Math.abs(u32le(22)|0),"bmp");
 if(b.length>=30&&ascii(0,4)==="RIFF"&&ascii(8,4)==="WEBP"){
   const kind=ascii(12,4);
   if(kind==="VP8X") return ok(1+(b[24]|(b[25]<<8)|(b[26]<<16)),
     1+(b[27]|(b[28]<<8)|(b[29]<<16)),"webp");
   if(kind==="VP8L"&&b[20]===0x2f){
     const bits=b[21]|(b[22]<<8)|(b[23]<<16)|(b[24]<<24);
     return ok(1+(bits&0x3fff),1+((bits>>14)&0x3fff),"webp");
   }
   if(kind==="VP8 "&&b[23]===0x9d&&b[24]===0x01&&b[25]===0x2a)
     return ok(u16le(26)&0x3fff,u16le(28)&0x3fff,"webp");
   return null;
 }
 if(b.length>=4&&b[0]===0xff&&b[1]===0xd8){
   let o=2;
   while(o+4<=b.length){
     if(b[o]!==0xff){ o++; continue; }
     let marker=b[o+1];
     while(marker===0xff&&o+2<b.length){ o++; marker=b[o+1]; }
     if(marker===0xd9||marker===0xda) break;
     if(marker===0x01||(marker>=0xd0&&marker<=0xd8)){ o+=2; continue; }
     const len=u16be(o+2); if(len<2||o+2+len>b.length&&!(marker>=0xc0&&marker<=0xcf)) break;
     if(marker>=0xc0&&marker<=0xcf&&![0xc4,0xc8,0xcc].includes(marker))
       return ok(u16be(o+7),u16be(o+5),"jpeg");
     o+=2+len;
   }
   return null;
 }
 for(let o=0;o+16<=b.length;o++)
   if(ascii(o,4)==="ispe") return ok(u32be(o+8),u32be(o+12),"avif");
 return null;
}
async function measurePosterImage(url){
 try{
  const res=await fetchTimeout(url,{headers:{"User-Agent":UA,
    Accept:"image/*",Range:"bytes=0-262143"}},4000);
  if(!res.ok&&res.status!==206) return null;
  const buf=new Uint8Array(await res.arrayBuffer());
  const dims=parseImageDimensions(buf.subarray(0,262144));
  if(!dims) return null;
  const ratio=dims.width/dims.height;
  return {...dims,ratio,band:tmdbPosterBand(ratio),measured:true};
 }catch{ return null; }
}
async function elcinemaPoster(title,year,type,identity){
 const id=/^\d+$/.test(String(identity?.elcinema||""))?String(identity.elcinema):null;
 if(!id) return null;
 const base={ok:true,source:"elcinema-poster",title,year:year||null,poster:null,ext:{elcinema:id}};
 try{
  const res=await fetchTimeout("https://elcinema.com/work/"+id+"/",
    {headers:{"User-Agent":UA,Accept:"text/html"}},6000);
  if(!res.ok) return {...base,settled:false,failedSources:["elcinema-http-"+res.status]};
  const parsed=parseElCinemaWork(await res.text(),id);
  if(!parsed) return {...base,settled:false,failedSources:["elcinema-unparsed"]};
  const want=/^(tv|series|episode)$/i.test(type||"")?"series":type==="anime"?null:"movie";
  if(want&&parsed.type!==want)
    return {...base,settled:true,ambiguous:true,failedSources:["elcinema-type-mismatch"]};
  if(year&&parsed.year&&Math.abs(parsed.year-year)>1)
    return {...base,settled:true,ambiguous:true,failedSources:["elcinema-year-mismatch"]};
  const names=[title,identity?.alt].filter(Boolean);
  const titleMatch=names.some(n=>arabicTitleKey(n)===arabicTitleKey(parsed.title)
    ||normU(n)===normU(parsed.title));
  const imdbId=/^tt\d+$/.test(String(identity?.imdbId||""))?identity.imdbId:null;
  if(!titleMatch&&!imdbId)
    return {...base,settled:true,ambiguous:true,failedSources:["elcinema-title-unproven"]};
  if(!parsed.poster) return {...base,settled:true,failedSources:["elcinema-no-poster"],
    ext:{elcinema:id,...(imdbId?{imdb:imdbId}:{})}};
  const measured=await measurePosterImage(parsed.poster);
  return {...base,poster:parsed.poster,
    band:measured?measured.band:null,
    width:measured?.width||null,height:measured?.height||null,
    ratio:measured?.ratio||null,measured:!!measured,
    settled:true,
    failedSources:measured?[]:["elcinema-measure-unproven"],
    identityProof:"elcinema:"+id+(titleMatch?"+title-year-type":" +imdb-pair").replace(" ",""),
    ext:{elcinema:id,...(imdbId?{imdb:imdbId}:{})}};
 }catch{
  return {...base,settled:false,failedSources:["elcinema-timeout"]};
 }
}
async function anilistPosterIdentity(title,year,type,identity,names){
 const aniId=Number(identity?.anilist)||null, malId=Number(identity?.mal)||null;
 const mapAni=md=>{
   if(!md?.id) return null;
   const y=md.seasonYear||md.startDate?.year||null;
   if(year&&y&&Math.abs(y-year)>1) return null;
   if(aniId&&md.id!==aniId) return null;
   if(malId&&md.idMal!==malId) return null;
   if(type==="movie"&&/^(TV|TV_SHORT)$/.test(md.format||"")) return null;
   if(/^(tv|series|episode)$/i.test(type||"")&&md.format==="MOVIE") return null;
   const raw=md.coverImage?.extraLarge||md.coverImage?.large||null;
   const poster=raw&&!/\/default\.(?:jpg|png)/i.test(raw)?raw:null;
   return {ok:true,source:"anilist-poster",title,year:year||null,poster,band:null,
     settled:true,failedSources:poster?[]:["anilist-no-cover"],
     identityProof:"anilist:"+md.id+(md.idMal?"+mal:"+md.idMal:""),
     ext:{anilist:md.id,...(md.idMal?{mal:md.idMal}:{})}};
 };
 try{
  if(aniId||malId){
   const data=await anilistGql(
     "query($id:Int,$idMal:Int){Media(id:$id,idMal:$idMal,type:ANIME){id idMal title{english romaji} synonyms seasonYear startDate{year} format coverImage{extraLarge large medium}}}",
     {id:aniId,idMal:malId});
   return mapAni(data?.Media)||{ok:true,source:"anilist-poster",title,year:year||null,
     poster:null,settled:true,ambiguous:true,failedSources:["anilist-identity-mismatch"],ext:{}};
  }
  for(const n of [...new Set([title,...(names||[]),identity?.alt].filter(Boolean))]){
   const data=await anilistGql(
     "query($s:String){Page(page:1,perPage:10){media(search:$s,type:ANIME,sort:SEARCH_MATCH){id idMal title{english romaji} synonyms seasonYear startDate{year} format coverImage{extraLarge large medium}}}}",
     {s:n});
   const matches=[...new Map((data?.Page?.media||[])
     .filter(x=>[x.title?.english,x.title?.romaji,...(x.synonyms||[])].filter(Boolean)
       .some(v=>normU(v)===normU(n)))
     .map(x=>[x.id,x])).values()];
   const exact=year?matches.filter(x=>(x.seasonYear||x.startDate?.year)===year):matches;
   const pool=exact.length?exact:matches;
   if(pool.length===1){ const hit=mapAni(pool[0]); if(hit) return hit; }
   if(pool.length>1) return {ok:true,source:"anilist-poster",title,year:year||null,
     poster:null,settled:true,ambiguous:true,failedSources:["anilist-ambiguous"],ext:{}};
  }
  return {ok:true,source:"anilist-poster",title,year:year||null,poster:null,
    settled:true,failedSources:["anilist-not-found"],ext:{}};
 }catch{
  return {ok:true,source:"anilist-poster",title,year:year||null,poster:null,
    settled:false,failedSources:["anilist-timeout"],ext:{}};
 }
}

/* MAL is the approved anime identity primary (Ahmad 2026-12-29).
   Official API only, Client ID from Worker secret, never Jikan or
   scraping. Public anime search/detail needs X-MAL-CLIENT-ID; the
   client secret is reserved for OAuth and is not sent here. Cover
   dimensions are measured from the image file itself. This path is
   shadow-only until Ahmad approves the decision gate. */
async function malPosterIdentity(title,year,type,identity,names,env){
 const started=Date.now();
 const base={ok:true,source:"mal-poster",title,year:year||null,poster:null,ext:{}};
 const done=x=>({...x,elapsedMs:Date.now()-started});
 if(!env?.MAL_CLIENT_ID)
   return done({...base,settled:false,failedSources:["mal-no-key"]});
 const fields="id,title,main_picture,alternative_titles,start_date,media_type,num_episodes";
 const headers={"X-MAL-CLIENT-ID":env.MAL_CLIENT_ID,Accept:"application/json","User-Agent":UA};
 const malId=/^\d+$/.test(String(identity?.mal||""))?String(identity.mal):null;
 const yearOf=x=>Number(String(x?.start_date||"").slice(0,4))||null;
 const namesOf=x=>[x?.title,x?.alternative_titles?.en,x?.alternative_titles?.ja,
   ...(x?.alternative_titles?.synonyms||[])].filter(Boolean);
 const compatible=x=>{
   if(!x?.id) return false;
   if(malId&&String(x.id)!==malId) return false;
   const y=yearOf(x);
   if(year&&y&&Math.abs(y-year)>1) return false;
   const mt=String(x.media_type||"").toLowerCase();
   if(type==="movie"&&mt&&mt!=="movie") return false;
   if(/^(tv|series|episode)$/i.test(type||"")&&mt==="movie") return false;
   return true;
 };
 const mapMal=async x=>{
   const poster=x?.main_picture?.large||x?.main_picture?.medium||null;
   const measured=poster?await measurePosterImage(poster):null;
   return done({...base,poster,
     band:measured?measured.band:null,
     width:measured?.width||null,height:measured?.height||null,
     ratio:measured?.ratio||null,measured:!!measured,
     settled:true,
     failedSources:poster?(measured?[]:["mal-measure-unproven"]):["mal-no-cover"],
     identityProof:"mal:"+x.id,
     ext:{mal:x.id},
     malTitle:x.title||null,malYear:yearOf(x),malMediaType:x.media_type||null,
     malEpisodes:x.num_episodes??null});
 };
 try{
  if(malId){
   const res=await fetchTimeout("https://api.myanimelist.net/v2/anime/"+malId+
     "?fields="+encodeURIComponent(fields),{headers},6000);
   if(!res.ok) return done({...base,settled:res.status===404,
     failedSources:["mal-http-"+res.status]});
   const x=await res.json();
   return compatible(x)?await mapMal(x)
     :done({...base,settled:true,ambiguous:true,failedSources:["mal-identity-mismatch"]});
  }
  for(const n of [...new Set([title,...(names||[]),identity?.alt].filter(Boolean))]){
   const q=String(n).trim(); if(q.length<3) continue;
   const res=await fetchTimeout("https://api.myanimelist.net/v2/anime?q="+
     encodeURIComponent(q)+"&limit=10&fields="+encodeURIComponent(fields),{headers},6000);
   if(!res.ok) return done({...base,settled:false,failedSources:["mal-http-"+res.status]});
   const rows=(await res.json())?.data?.map(d=>d.node).filter(Boolean)||[];
   const matches=[...new Map(rows.filter(x=>compatible(x)&&
     namesOf(x).some(v=>normU(v)===normU(q))).map(x=>[x.id,x])).values()];
   const exact=year?matches.filter(x=>yearOf(x)===year):matches;
   const pool=exact.length?exact:matches;
   if(pool.length===1) return await mapMal(pool[0]);
   if(pool.length>1) return done({...base,settled:true,ambiguous:true,
     failedSources:["mal-ambiguous"]});
  }
  return done({...base,settled:true,failedSources:["mal-not-found"]});
 }catch{
  return done({...base,settled:false,failedSources:["mal-timeout"]});
 }
}
function posterShadowSummary(x){
 const c=shadowCandidate(x); if(!c) return null;
 return {poster:c.poster,source:c.source,band:c.band,bandAssumed:c.bandAssumed,
   width:c.width,height:c.height,ratio:c.ratio,measured:c.measured,
   settled:c.settled??null,ambiguous:c.ambiguous,failedSources:c.failedSources,ext:c.ext,
   elapsedMs:x?.elapsedMs??null,malTitle:x?.malTitle||null,malYear:x?.malYear||null,
   malMediaType:x?.malMediaType||null,malEpisodes:x?.malEpisodes??null};
}
async function posterLookup(title,year,type,source,identity,env){
 const shadowEnabled=identity?.shadow===true&&!source;
 const names=[...new Set([title,...(POSTER_ALIASES[normT(title)]||[]),
   ...(POSTER_ALIASES[normU(title)]||[]),
   identity?.alt,identity?.originalTitle,...(identity?.akaTitles||[])].filter(Boolean))];
 if(source==="tmdb"){ try{ return await tmdbPoster(title,year,type,identity,env,names); }
  catch(e){ return {ok:true,source:"tmdb-poster",title,year:year||null,poster:null,ext:{},
   complete:false,partial:true,failedSources:["tmdb-http-"+(e?.status||"error")]}; } }
 if(source==="letterboxd")
  return posterLookupChain(title,year,type,source,identity).catch(()=>({ok:true,source:"letterboxd-poster",title,year:year||null,poster:null,ext:{},complete:false,partial:true,failedSources:["letterboxd"]}));
 const isFilm=! /^(tv|series|episode)$/i.test(type||"")&&(type!=="anime"||/^tt\d+$/.test(String(identity?.imdbId||identity?.id||""))); /* v358: anime films with proven IMDb id get Letterboxd too */
 const cleanPin=cleanPosterPin(title,year,type,identity);
 if(cleanPin&&!identity?.shadow) return cleanPin;
 /* per-source budgets: one slow source must not hold the whole
    decision past the client's timeout (decision died, barred art
    stayed, retry throttled). A timed-out source is unsettled —
    it can never prove blur, but a settled full variant from
    another source still wins now. */
 const budget=(promise,ms,fallback)=>Promise.race([promise,
   new Promise(res=>setTimeout(()=>res(fallback),ms))]);
 const shadowCategory=shadowEnabled?posterShadowCategory({type,
   category:identity?.category,lang:identity?.lang,country:identity?.country,
   title,alt:identity?.alt,elcinema:identity?.elcinema,
   anilist:identity?.anilist,mal:identity?.mal}):null;
 /* Shadow evidence reuses the current TMDB/Letterboxd/chain fan-out.
    Only the category primary that current code does not already
    prove is fetched, in parallel, and only in gated shadow mode:
    exact elCinema identity for Arabic, official MAL identity for
    anime. AniList is not fetched as a competing-service fallback
    without explicit permission. No client paint changes. */
 const shadowExtraPromise=!shadowEnabled?Promise.resolve(null)
   :shadowCategory==="arabic"&&identity?.elcinema
     ?budget(elcinemaPoster(title,year,type,identity),9000,
       {ok:true,source:"elcinema-poster",title,year:year||null,poster:null,
        settled:false,failedSources:["elcinema-timeout"],ext:{elcinema:identity.elcinema}})
   :shadowCategory==="anime"
     ?budget(malPosterIdentity(title,year,type,identity,names,env),9000,
       {ok:true,source:"mal-poster",title,year:year||null,poster:null,
        settled:false,failedSources:["mal-timeout"],ext:{}})
   :Promise.resolve(null);
 const [tmdb,letterboxd,chain,shadowExtra]=await Promise.all([
  env?.TMDB_API_KEY?budget(tmdbPoster(title,year,type,identity,env,names)
    .catch(e=>({ok:true,source:"tmdb-poster",title,year:year||null,poster:null,ext:{},
      complete:false,partial:true,settled:false,failedSources:["tmdb-http-"+(e?.status||"error")]})),
    6000,{ok:true,source:"tmdb-poster",title,year:year||null,poster:null,ext:{},
      complete:false,partial:true,settled:false,failedSources:["tmdb-timeout"]})
   :Promise.resolve({ok:true,source:"tmdb-poster",title,year:year||null,poster:null,ext:{},
      complete:false,partial:true,settled:false,needsKey:true,failedSources:["tmdb-no-key"]}),
  isFilm?budget(letterboxdPoster(title,year,identity)
    .catch(()=>({ok:true,source:"letterboxd-poster",title,year:year||null,poster:null,settled:false,ext:{}})),
    4000,{ok:true,source:"letterboxd-poster",title,year:year||null,poster:null,settled:false,ext:{}})
   :Promise.resolve(null),
  budget(posterLookupChain(title,year,type,null,identity)
    .catch(()=>({ok:true,source:"imdb-poster",title,year:year||null,poster:null,settled:false,
      complete:false,partial:true,failedSources:["poster"],ext:{}})),
    6000,{ok:true,source:"imdb-poster",title,year:year||null,poster:null,settled:false,
      complete:false,partial:true,failedSources:["poster"],ext:{}}),
  shadowExtraPromise,
 ]);
 /* Identity discovered by the chain itself (IMDb exact match)
    resolves a TMDB same-name ambiguity in the SAME decision:
    Bad Day title-only was tmdb-ambiguous while chain returned
    tt37593192, so barred IMDb art won forever. Retry TMDB by
    that proven id before picking. */
 let tmdbFinal=tmdb;
 const chainId=chain?.ext?.imdb;
 if(env?.TMDB_API_KEY&&chainId&&/^tt\d+$/.test(chainId)
   &&(!tmdb?.poster||(tmdb.failedSources||[]).includes("tmdb-ambiguous"))){
   const retry=await budget(tmdbPoster(title,year,type,{...identity,imdbId:chainId},env,names)
     .catch(()=>null),6000,null);
   if(retry?.poster) tmdbFinal=retry;
 }
 const pick=pickServerPoster({tmdb:tmdbFinal,letterboxd,chain});
 const tmdbFailed=(tmdbFinal?.failedSources||[]).some(f=>/^tmdb-(ambiguous|http|no-key|timeout)/.test(f));
 const blur=posterBlurProven({tmdb:tmdbFinal,letterboxd,chain,pick,isFilm});
 const posterState=pick?.poster?"present"
  :(!tmdbFailed&&chain?.settled!==false&&(!isFilm||letterboxd?.settled===true)
    &&(tmdb?.failedSources||[]).some(f=>/^tmdb-(not-found|no-poster|barred|ambiguous)$/.test(f))
    &&!(chain?.failedSources||[]).some(f=>f!=="poster"))
    ?"absent-proven":"failed"; /* v369 honest placeholder state */
 const current={...pick,blur,posterState,complete:!!pick?.poster&&!blur&&!tmdbFailed,
  partial:!pick?.poster||blur||tmdbFailed,
  failedSources:[...new Set([...(pick?.failedSources||[]),
    ...(tmdbFailed?tmdbFinal.failedSources:[])])]};
 if(!shadowEnabled) return current;
 const elcinema=shadowCategory==="arabic"?shadowExtra:null;
 const mal=shadowCategory==="anime"?shadowExtra:null;
 const anilist=shadowCategory==="anime"&&chain?.source==="anilist-poster"?chain:null;
 const decision=buildPosterShadowDecision({category:shadowCategory,
   tmdb:tmdbFinal,letterboxd,chain,elcinema,anilist,mal,current,isFilm});
 return {...current,shadow:{enabled:true,mode:"compare-only",epoch:POSTER_SHADOW_EPOCH,
   category:shadowCategory,decision,
   current:{poster:current.poster||null,source:current.source||null,
     band:current.band??null,blur:!!current.blur,
     complete:!!current.complete,partial:!!current.partial,
     failedSources:current.failedSources||[]},
   candidates:{tmdb:posterShadowSummary(tmdbFinal),
     letterboxd:posterShadowSummary(letterboxd),
     chain:posterShadowSummary(chain),
     elcinema:posterShadowSummary(elcinema),
     mal:posterShadowSummary(mal),
     anilist:posterShadowSummary(anilist)}}};
}
/* ===== FEED PAYLOAD enrichment + /cards batch =====
   One server pass decides poster (frame-true or proven blur) and
   ratings for feed items and for the client's visible pool cards
   (mood/discovery/Arabic/library), in ONE request. The client
   paints the payload instantly and seals it; no per-card fan-out
   ever runs on the phone for a visible card again. */
export function applyCardEnrichment(item,posterRes,ratingsRes){
 if(!item||typeof item!=="object") return item;
 const band=posterRes?.band;
 /* Only a frame-true winner, a proven-blur winner, or art for a
    card that had none may replace feed art in the payload. A
    barred unproven pick is NOT attached: the client must never
    seal it, and the next payload/batch retries the decision. */
 const _pin=cleanPosterPin(item.title,item.year||null,item.type||"movie",
   {director:item.director||(item.directors||[]).join("|"),
    limitedReleaseDate:item.limitedReleaseDate||item.limitedIso||null});
 const _weaker=item.posterBand!=null&&item.posterBand<=0.012
   &&band!=null&&band>item.posterBand;
 if(posterRes?.poster&&!_weaker
   &&!(_pin&&posterRes.poster!==_pin.poster)
   &&(posterRes.blur||(band!=null&&band<=0.012))){ /* v358: barred unproven (fan/book) art never paints/seals */
   item.poster=posterRes.poster;
   /* Band is attached ONLY for a decided winner (frame-true or
      proven blur). Barred art filling an empty card paints as
      known art but carries no band, so enrichment/decision keeps
      retrying instead of reading it as decided forever. */
   if(band!=null&&(posterRes.blur||band<=0.012)){
     item.posterBand=band; item.posterBlur=!!posterRes.blur;
     if(posterRes.width) item.posterWidth=posterRes.width; }
 }
 if(ratingsRes){
   if(ratingsRes.imdb!=null&&item.imdbRating==null) item.imdbRating=ratingsRes.imdb;
   if(ratingsRes.imdb!=null&&item.imdb==null) item.imdb=ratingsRes.imdb;
   if(ratingsRes.rt!=null){ item.rt=ratingsRes.rt; item.rtKind=ratingsRes.rtKind||"critics"; }
   if(ratingsRes.lb!=null) item.lb=ratingsRes.lb;
   item.ratingsComplete=!!ratingsRes.complete;
   item.ratingsPartial=!!ratingsRes.partial;
   if(ratingsRes.ext) item.ext={...(item.ext||{}),...ratingsRes.ext};
 }
 if(posterRes?.posterState) item.posterState=posterRes.posterState;
 if(posterRes?.ext?.imdb&&!item.imdbId) item.imdbId=posterRes.ext.imdb;
 return item;
}
const FEED_ENRICH={
 "/releases":r=>[...(r.recent||[]).slice(0,24),...(r.upcoming||[]).slice(0,12)],
 "/trending":r=>[...(r.movies||[]).slice(0,12),...(r.series||[]).slice(0,12),...(r.anime||[]).slice(0,8)],
 "/boxoffice":r=>(r.items||[]).slice(0,10),
 "/onthisday":r=>(r.items||[]).slice(0,12),
 "/genre":r=>(r.items||[]).slice(0,12),
};
/* Direct enrichment poster (2026-12-28, live /releases proof:
   Jumanji/Bad Day carried _enrichTriedAt, no posterBand and the
   barred Amazon art, while /poster by IMDb id answered the full
   TMDB 2:3 in ~1s and Werwulf alone landed): the full server
   decision (TMDB + Letterboxd pages + IMDb/Wikipedia/iTunes/
   TVMaze chain, per card, 8 at once) cannot finish inside the
   feed budget, so almost every card timed out undecided.
   Enrichment therefore goes TMDB DIRECT first — /find by IMDb
   id (or strict title search) + /images, two requests — and a
   frame-true variant decides the card at once. Only a barred/
   missing/ambiguous TMDB answer spends one more direct source
   (Letterboxd film page, frame-true by construction, identity
   guarded). No chain ever runs under the enrichment budget;
   blur is never proven here (that needs every source settled,
   via the client's /poster decision), and an undecided card
   stays honestly undecided for the next payload. */
async function enrichPosterDirect(x,type,identity,env,deadline){
 const race=(p,ms)=>Promise.race([p.catch(()=>null),
   new Promise(res=>setTimeout(()=>res(null),Math.max(250,ms)))]);
 const left=()=>deadline-Date.now();
 const isFilm=! /^(tv|series|episode)$/i.test(type||"")&&(type!=="anime"||/^tt\d+$/.test(String(identity?.imdbId||identity?.id||""))); /* v358: anime films with proven IMDb id get Letterboxd too */
 const cleanPin=cleanPosterPin(x.title,x.year||null,type,identity);
 if(cleanPin) return cleanPin;
 let tmdb=null;
 if(env?.TMDB_API_KEY&&left()>250){
  const names=[...new Set([x.title,x.originalTitle,
    ...(POSTER_ALIASES[normT(x.title)]||[]),
    ...(POSTER_ALIASES[normU(x.title)]||[])].filter(Boolean))];
  tmdb=await race(tmdbPoster(x.title,x.year||null,type,identity,env,names),
    Math.min(left(),6000));
  if(tmdb?.poster&&tmdb.band!=null&&tmdb.band<=0.012) return tmdb;
 }
 if(isFilm&&left()>750){
  /* Direct pages only (<=3): letterboxdPoster full mode fetches
     up to 7 slug pages and alone blew the subrequest budget. */
  const pages=await race(letterboxdPages(x.title,x.year||null,"direct"),
    Math.min(left(),4000));
  const pick=pages?pickLetterboxdMatch(pages.filter(v=>v.poster),x.title,x.year||null,identity):null;
  if(pick?.poster) return {ok:true,source:"letterboxd-poster",poster:pick.poster,
    band:0,blur:false,ext:{letterboxd:pick.slug}};
 }
 return tmdb;
}
export function enrichItemDone(x){
 /* v340: done means poster decided AND every displayed rating
    present. rt||lb called Bluey/Evangelion done with LB «—». */
 return x?.posterBand!=null&&(x.imdbRating??x.imdb)!=null&&x.rt!=null&&x.lb!=null;
}
/* SUBREQUEST BUDGET (live forensic 2026-12-28 + v356 lanes):
   Cloudflare free Workers allow 50 subrequests per invocation.
   Poster decision stays 4 cards/invocation (TMDB find+images and
   Letterboxd <=3 pages). Visible ratings no longer ride this
   combined call: /ratings-batch is source-separated (8 unknown or
   12 known-identity works, measured in RATINGS_BATCH_BUDGET), so a
   poster hunt cannot delay a rating paint and vice versa. Feed
   snapshots still enrich both, but in PARALLEL phases; the shared
   Letterboxd page cache/coalescing prevents duplicate page fetches
   between lanes. Legacy /cards without mode keeps both for old
   clients; v356 sends mode=poster. */
export const ENRICH_BATCH=4;
async function enrichCardItems(items,env,budgetMs=9000,opts={}){
 const mode=opts.mode||"both";
 const modeDone=x=>mode==="poster"?x.posterBand!=null
   :mode==="ratings"?(x.imdbRating??x.imdb)!=null&&x.rt!=null&&x.lb!=null
   :enrichItemDone(x);
 const todo=(items||[]).filter(x=>x?.title&&!modeDone(x)
   &&Date.now()-(x._enrichTriedAt||0)>2*60e3).slice(0,ENRICH_BATCH);
 if(!todo.length) return items;
 const deadline=Date.now()+budgetMs;
 const race=(p,ms)=>Promise.race([p.catch(()=>null),
   new Promise(res=>setTimeout(()=>res(null),Math.max(250,ms)))]);
 const identityOf=x=>({imdbId:/^tt\d+$/.test(String(x.imdbId||x.ext?.imdb||""))?(x.imdbId||x.ext.imdb):null,
   alt:x.alt||x.originalTitle||null,originalTitle:x.originalTitle||null,akaTitles:x.akaTitles||[],
   director:x.director||(Array.isArray(x.directors)?x.directors.map(d=>typeof d==="string"?d:d?.name).filter(Boolean).join("|"):null),
   limitedReleaseDate:x.limitedReleaseDate||x.limitedIso||null,
   runtime:null,date:x.releaseDate||null,
   anim:(x.type||"movie")==="anime"?true:null});
 todo.forEach(x=>{ x._enrichTriedAt=Date.now(); });
 const posterPhase=()=>Promise.all(todo.map(async x=>{
   if(x.posterBand!=null||Date.now()>=deadline) return;
   const p=await enrichPosterDirect(x,x.type||"movie",identityOf(x),env,deadline);
   applyCardEnrichment(x,p,null);
 }));
 const ratingsPhase=()=>Promise.all(todo.map(async x=>{
   const need={rt:x.rt==null,lb:x.lb==null,imdb:(x.imdbRating??x.imdb)==null};
   if(!(need.rt||need.lb||need.imdb)||Date.now()>=deadline) return;
   const r=await race(ratingsLookup(x.title,x.year||null,x.type||"movie",false,
     x.originalTitle||null,identityOf(x).imdbId,{direct:true,need,
       stage:x.stage||null,releaseDate:x.releaseDate||x.iso||null,
       ext:x.ext||null,edge:false}),
     Math.max(1000,deadline-Date.now()));
   applyCardEnrichment(x,null,r);
 }));
 /* v356: neither lane waits for the other inside a feed snapshot.
    Visible work uses separate invocations entirely. */
 await Promise.all([mode==="ratings"?Promise.resolve():posterPhase(),
   mode==="poster"?Promise.resolve():ratingsPhase()]);
 todo.forEach(x=>{ if(modeDone(x)) delete x._enrichTriedAt; });
 return items;
}
async function enrichFeedResult(path,result,env,opts={}){
 try{
  const items=FEED_ENRICH[path](result);
  await enrichCardItems(items,env,9000,{mode:"both",...opts});
  /* An undecided card must not ride a 6-hour edge/in-memory cache
     as if the payload were complete (live /releases: 23/24 recent
     cards undecided with _enrichTriedAt, cached complete). Mark
     the payload partial so caches stay short and the client
     revalidates instead of sealing the barred snapshot. */
  if(items.some(x=>x?.title&&!enrichItemDone(x))){
   result.partial=true; result.complete=false;
   result.failedSources=[...new Set([...(result.failedSources||[]),"enrichment"])];
  }
 }catch{}
 return result;
}
/* Visible poster decisions: items=title~year~type~imdbId~alt~rt~lb;…
   (client sends nearest first). v356 mode=poster is poster-only;
   ratings travel in /ratings-batch. No mode = legacy both-lane
   compatibility for an older cached client. */
async function cardsLookup(param,env,mode="both",opts={}){
 const items=String(param||"").split(";").filter(Boolean).slice(0,24).map(s=>{
   const [title,year,type,imdbId,alt,rtExt,lbExt]=s.split("~").map(v=>{ try{return decodeURIComponent(v||"");}catch{return v||"";} });
   return title?{title:title.slice(0,200),year:+year||null,type:type||"movie",
     originalTitle:alt?alt.slice(0,200):null,
     imdbId:/^tt\d+$/.test(imdbId||"")?imdbId:null,poster:null,
     ext:{imdb:/^tt\d+$/.test(imdbId||"")?imdbId:null,
       rottentomatoes:rtExt&&/^(m|tv)\/[a-z0-9_-]+$/i.test(rtExt)?rtExt:null,
       letterboxd:lbExt&&/^[a-z0-9-]+$/i.test(lbExt)?lbExt:null}}:null;
 }).filter(Boolean);
 const safeMode=["poster","ratings","both"].includes(mode)?mode:"both";
 await enrichCardItems(items,env,20000,{mode:safeMode,...opts});
 return {ok:true,source:"cards-batch",mode:safeMode,items:items.map(x=>({title:x.title,year:x.year,type:x.type,
   imdbId:x.imdbId||x.ext?.imdb||null,poster:x.poster||null,
   posterBand:x.posterBand??null,posterBlur:!!x.posterBlur,posterWidth:x.posterWidth||null,
   imdbRating:x.imdbRating??x.imdb??null,rt:x.rt??null,rtKind:x.rtKind||null,lb:x.lb??null,
   ratingsComplete:!!x.ratingsComplete,ratingsPartial:!!x.ratingsPartial,
   ext:x.ext||null}))};
}
/* v94 /trailer: server-side YouTube search (public Piped/Invidious
   instances the client used are dead, trailers never played).
   Accept only a result whose title names the film + trailer/teaser,
   preferring official channels; honest null otherwise. */
export function parseTrailerHtml(html,title,year,aliases=[]){
 const names=[...new Set([title,...(aliases||[])].map(x=>String(x||"").trim()).filter(Boolean))]
   .map(x=>({raw:x,norm:normT(x)})).filter(x=>x.norm).slice(0,8);
 if(!names.length) return null; /* Arabic-only title cannot be verified here */
 const re=/"videoId":"([\w-]{6,})"[\s\S]{0,600}?"title":\{"runs":\[\{"text":"((?:[^"\\]|\\.)*)"\}\]/g;
 let m,best=null,bestScore=-1;
 while((m=re.exec(html))){
  let t; try{ t=JSON.parse('"'+m[2]+'"'); }catch{ t=m[2]; }
  const n=normT(t);
  if(!/trailer|teaser/.test(n)) continue;
  if(/\b(reaction|review|explained|breakdown|fan made|fanmade|concept trailer|fan trailer)\b/.test(n)) continue;
  const years=[...n.matchAll(/\b(19|20)\d{2}\b/g)].map(x=>Number(x[0]));
  if(year&&years.some(y=>Math.abs(y-year)>1)) continue;
  let matched=null;
  for(const cand of names){
   const nt=cand.norm; let at=n.indexOf(nt);
   while(at>=0){
    const before=at===0?"":n[at-1], after=n.slice(at+nt.length);
    /* Exact-title boundary per proven alias: "Dune" must not
       match "Dune Part Two"; a sequel/part/number continuation
       rejects, while official/international/theatrical/trailer/
       teaser/year/HD continuations accept (Peanuts official and
       international titles both match their proven names). */
    const sequel=/^\s+(part\s+)?(2|3|4|5|ii|iii|iv|v|two|three|sequel|prequel)\b/.test(after)
      &&!/^\s+(part\s+)?(2|3|4|5|ii|iii|iv|v|two|three)\b/.test(" "+nt.split(" ").slice(-2).join(" "));
    const okBefore=!before||before===" ";
    const okAfter=!after||/^\s+(official|international|theatrical|trailer|teaser|hd|4k|\d{4}\b)/.test(after)
      ||/^\s*\|/.test(after);
    if(okBefore&&okAfter&&!sequel){ matched=cand.raw; break; }
    at=n.indexOf(nt,at+1);
   }
   if(matched) break;
  }
  if(!matched) continue;
  let score=0;
  if(/trailer/.test(n)) score+=3;
  if(/teaser/.test(n)) score+=1;
  if(/official/.test(n)) score+=2;
  if(year&&n.includes(String(year))) score+=1;
  if(score>bestScore){ bestScore=score; best={videoId:m[1],title:t,matchedTitle:matched}; }
 }
 return best&&bestScore>=1?best:null;
}
async function trailerLookup(title,year,aliases=[],type){
 const names=[...new Set([title,...(aliases||[])].map(x=>String(x||"").trim()).filter(Boolean))].slice(0,8);
 const searched=[]; let searchFailed=false;
 for(const name of names.slice(0,4)){
  searched.push(name);
  try{
   const q=encodeURIComponent(name+" "+(year||"")+" official trailer");
   const res=await fetchTimeout("https://www.youtube.com/results?search_query="+q+"&hl=en",
    {headers:{"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36","Accept-Language":"en-US,en;q=0.9"}},8000);
   if(!res.ok){ searchFailed=true; continue; }
   const hit=parseTrailerHtml(await res.text(),name,year,names);
   if(hit) return {ok:true,source:"youtube-search",title,year:year||null,type:type||null,
     videoId:hit.videoId,videoTitle:hit.title,matchedTitle:hit.matchedTitle,
     searchedTitles:searched,complete:true,partial:false,failedSources:[]};
  }catch{ searchFailed=true; }
 }
 return {ok:true,source:"youtube-search",title,year:year||null,type:type||null,videoId:null,
   searchedTitles:searched,failureKind:searchFailed?"search-failed":"not-found",
   complete:false,partial:true,failedSources:[searchFailed?"youtube":"youtube-search"]};
}
