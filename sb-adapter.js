/* Tournées flyers : accès aux données via Supabase.
   - Élus : lien envoyé par l'admin (…#c=<campagne>&k=<numéro>), aucun compte. Lecture de la tournée et coches seulement.
   - Admin : adresse + mot de passe du compte Supabase de l'administrateur. Tout est modifiable.
   Expose window.claude.use("db") / use("user") avec la même interface que la version claude.ai,
   pour que le code de l'appli reste identique. */
(function(){
const C=window.FLYERS_CONFIG||{};
const sb=window.supabase.createClient(C.supabaseUrl,C.supabaseAnonKey,{auth:{persistSession:true,autoRefreshToken:true,detectSessionInUrl:false}});
window.__sb=sb;
const $=id=>document.getElementById(id);
const LS={get:k=>{try{return localStorage.getItem("fly."+k)}catch(e){return null}},set:(k,v)=>{try{v==null?localStorage.removeItem("fly."+k):localStorage.setItem("fly."+k,v)}catch(e){}}};
const parentOf=p=>p.split("/").slice(0,-1).join("/");
const POLL=3000;

/* ---------- cache façon « documents » partagé par les deux modes ---------- */
const cache=new Map();const listeners=new Set();let loaded=null;
function snap(path){const d=cache.get(path);return {id:path.split("/").pop(),exists:d!==undefined,data:()=>d,metadata:{fromCache:false}}}
function notify(){listeners.forEach(f=>{try{f()}catch(e){console.error(e)}})}
function err(code,msg){const x=new Error(msg||code);x.code=code;return x}
function onDoc(path,next){let last;const f=()=>{const s=snap(path);const k=JSON.stringify(s.data());if(k!==last){last=k;next(s)}};listeners.add(f);loaded.then(f);return()=>listeners.delete(f)}
function onCol(path,next){let last;const f=()=>{const docs=[...cache.keys()].filter(k=>parentOf(k)===path).sort().map(snap);const k=JSON.stringify(docs.map(d=>[d.id,d.data()]));if(k!==last){last=k;next({docs,size:docs.length,empty:!docs.length})}};listeners.add(f);loaded.then(f);return()=>listeners.delete(f)}

/* ---------- mode administrateur : table kv, temps réel ---------- */
function adminDb(){
  const perr=e=>err((e&&(e.code==="42501"||/row-level security|permission/i.test(e.message||"")))?"invalid_argument":"unavailable",e&&e.message);
  async function loadAll(){const seen=new Set();let from=0;const step=1000;for(;;){const {data,error}=await sb.from("kv").select("path,data").range(from,from+step-1);if(error)throw perr(error);data.forEach(r=>{cache.set(r.path,r.data);seen.add(r.path)});if(data.length<step)break;from+=step}
    [...cache.keys()].forEach(k=>{if(!seen.has(k))cache.delete(k)})}
  loaded=loadAll().catch(e=>console.error(e));
  sb.channel("kv").on("postgres_changes",{event:"*",schema:"public",table:"kv"},p=>{
      if(p.eventType==="DELETE"){if(p.old&&p.old.path)cache.delete(p.old.path)}else if(p.new&&p.new.path)cache.set(p.new.path,p.new.data);notify()})
    .subscribe(st=>{if(st==="SUBSCRIBED")loadAll().then(notify).catch(()=>{})});
  document.addEventListener("visibilitychange",()=>{if(!document.hidden)loadAll().then(notify).catch(()=>{})});
  function docRef(path){return {path,id:path.split("/").pop(),
    async get(){await loaded;return snap(path)},
    async set(d){const v=JSON.parse(JSON.stringify(d));const old=cache.get(path);cache.set(path,v);notify();
      const {error}=await sb.from("kv").upsert({path,parent:parentOf(path),data:v});if(error){old===undefined?cache.delete(path):cache.set(path,old);notify();throw perr(error)}},
    async update(d){return this.set(Object.assign({},cache.get(path)||{},d))},
    async delete(){const old=cache.get(path);cache.delete(path);notify();const {error}=await sb.from("kv").delete().eq("path",path);if(error){if(old!==undefined)cache.set(path,old);notify();throw perr(error)}},
    onSnapshot:n=>onDoc(path,n),collection:p=>colRef(path+"/"+p)}}
  function colRef(path){return {path,doc:id=>docRef(path+"/"+id),onSnapshot:n=>onCol(path,n)}}
  return {doc:docRef,collection:colRef};
}

/* ---------- mode élu : fonctions flyers_* avec campagne + numéro, relecture toutes les 3 s ---------- */
function eluDb(camp,code,onBad){
  const pend=new Map();// coches envoyées pas encore confirmées par le serveur
  async function pull(){const {data,error}=await sb.rpc("flyers_state",{p_camp:camp,p_code:code});
    if(error){if(/trop_d_essais/.test(error.message||""))throw err("blocked");throw err("unavailable",error.message)}
    if(data&&data.error){onBad();throw err("bad_code")}
    const next=new Map();if(data.streets)next.set("config/streets",data.streets);if(data.zones)next.set("config/zones",data.zones);
    if(data.campaign)next.set("campaigns/"+camp,data.campaign);
    Object.entries(data.done||{}).forEach(([sid,v])=>next.set("campaigns/"+camp+"/done/"+sid,v));
    pend.forEach((v,p)=>{v===null?next.delete(p):next.set(p,v)});
    cache.clear();next.forEach((v,k)=>cache.set(k,v));notify()}
  loaded=pull().catch(e=>{console.error(e)});
  let t=null;const loop=()=>{clearTimeout(t);t=setTimeout(async()=>{if(!document.hidden){try{await pull();setStatus("")}catch(e){if(e.code==="unavailable")setStatus("Connexion perdue, nouvel essai…")}}loop()},POLL)};loop();
  document.addEventListener("visibilitychange",()=>{if(!document.hidden)pull().catch(()=>{})});
  const doneRe=new RegExp("^campaigns/"+camp.replace(/[^A-Za-z0-9_-]/g,"")+"/done/([A-Za-z0-9_-]+)$");
  function docRef(path){return {path,id:path.split("/").pop(),
    async get(){await loaded;return snap(path)},
    async set(d){
      if(path.startsWith("members/"))return;// le groupe choisi reste sur le téléphone
      const m=path.match(doneRe);if(!m)throw err("invalid_argument","réservé à l'administrateur");
      const v=JSON.parse(JSON.stringify(d));pend.set(path,v);cache.set(path,v);notify();
      try{const {data,error}=await sb.rpc("flyers_set_done",{p_camp:camp,p_code:code,p_street:m[1],p_done:true,p_group:String(v.byGroup||"")});
        if(error)throw err("unavailable",error.message);if(data==="numero_incorrect"){onBad();throw err("invalid_argument")}}
      catch(e){pend.delete(path);cache.delete(path);notify();throw e}
      await pull().catch(()=>{});pend.delete(path)},
    async update(d){throw err("invalid_argument","réservé à l'administrateur")},
    async delete(){const m=path.match(doneRe);if(!m)throw err("invalid_argument","réservé à l'administrateur");
      const old=cache.get(path);pend.set(path,null);cache.delete(path);notify();
      try{const {data,error}=await sb.rpc("flyers_set_done",{p_camp:camp,p_code:code,p_street:m[1],p_done:false,p_group:""});
        if(error)throw err("unavailable",error.message);if(data==="numero_incorrect"){onBad();throw err("invalid_argument")}}
      catch(e){pend.delete(path);if(old!==undefined)cache.set(path,old);notify();throw e}
      await pull().catch(()=>{});pend.delete(path)},
    onSnapshot:n=>onDoc(path,n),collection:p=>colRef(path+"/"+p)}}
  function colRef(path){return {path,doc:id=>docRef(path+"/"+id),onSnapshot:n=>onCol(path,n)}}
  return {doc:docRef,collection:colRef};
}

/* ---------- écran d'entrée ---------- */
function setStatus(t){const s=$("netStatus");if(s){s.textContent=t;s.hidden=!t}}
function show(id){["lgElu","lgAdmin"].forEach(x=>$(x).hidden=x!==id);$("lgMsg").textContent=""}
let resolveReady;const ready=new Promise(r=>resolveReady=r);
let session=null;window.FLYERS_MODE=null;
function enter(mode,db){window.FLYERS_MODE=mode;document.body.dataset.mode=mode;$("login").hidden=true;
  const w=$("whoami");if(w)w.textContent=mode==="admin"?(session&&session.user.email)||"admin":"";
  window.__flyersDb=db;resolveReady()}
async function tryElu(camp,code,silent){
  const {data,error}=await sb.rpc("flyers_state",{p_camp:camp,p_code:code});
  if(error){if(!silent)$("lgMsg").textContent=/trop_d_essais/.test(error.message||"")?"Trop d'essais : réessayez dans 10 minutes.":"Impossible de joindre la base. Vérifiez la connexion.";return false}
  if(data&&data.error){if(!silent)$("lgMsg").textContent="Numéro incorrect, ou campagne terminée.";return false}
  LS.set("camp",camp);LS.set("code",code);
  enter("elu",eluDb(camp,code,()=>{LS.set("code",null);location.reload()}));return true}
function wire(){
  $("lgToAdmin").onclick=()=>show("lgAdmin");$("lgToElu").onclick=()=>show("lgElu");
  $("lgAdmin").onsubmit=async e=>{e.preventDefault();$("lgAGo").disabled=true;$("lgMsg").textContent="Connexion…";
    const {data,error}=await sb.auth.signInWithPassword({email:$("lgAMail").value.trim(),password:$("lgAPass").value});$("lgAGo").disabled=false;
    if(error){$("lgMsg").textContent=/invalid/i.test(error.message)?"Adresse ou mot de passe incorrect.":"Connexion impossible : "+error.message;return}
    session=data.session;await enterAdmin()};
}
async function enterAdmin(){const {data,error}=await sb.rpc("flyers_is_admin");
  if(error||data!==true){await sb.auth.signOut();session=null;show("lgAdmin");$("lgMsg").textContent="Ce compte n'est pas administrateur (voir la dernière étape du script SQL).";return}
  enter("admin",adminDb())}

window.claude={use:async n=>{await ready;if(n==="db")return window.__flyersDb;if(n==="user")return {id:async()=>session?session.user.id:"",can:async()=>true,profiles:async()=>({})};return null}};
window.flyersLogout=async()=>{LS.set("code",null);if(session)await sb.auth.signOut();location.reload()};

document.addEventListener("DOMContentLoaded",async()=>{wire();
  const {data}=await sb.auth.getSession();
  if(data.session){session=data.session;return enterAdmin()}
  // lien envoyé par l'admin : …#c=<campagne>&k=<numéro>
  const h=new URLSearchParams(location.hash.slice(1));const hc=h.get("c"),hk=(h.get("k")||"").replace(/\D/g,"");
  if(hc||hk)history.replaceState(null,"",location.pathname+location.search);
  if(hc&&hk.length===6){if(await tryElu(hc,hk,false))return;$("login").hidden=false;const m=$("lgMsg").textContent;show("lgElu");$("lgMsg").textContent=/Trop|joindre/.test(m)?m:"Ce lien ne marche plus : demandez le nouveau lien à la mairie.";return}
  const camp=LS.get("camp"),code=LS.get("code");
  if(camp&&code&&await tryElu(camp,code,true))return;
  $("login").hidden=false;show("lgElu")});
})();
