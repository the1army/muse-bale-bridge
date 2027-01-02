// Durable two-layer inbox mocks: every scenario x30.
import test from "node:test";
import assert from "node:assert/strict";
import worker, { _resetSchemaForTests, durableWebhook, InboxHub,
  handleWebhookUpdate, sha256Hex } from "../worker.js";

const OWNER = 424242;
let baleCalls = [];
globalThis.fetch = async (url, init) => {
  baleCalls.push(String(url));
  return { ok: true, status: 200,
    json: async () => ({ ok: true, result: { message_id: 999 } }) };
};
class Stmt { constructor(db, sql){this.db=db;this.sql=sql.replace(/\s+/g," ").trim();}
  bind(...a){this.args=a;return this;}
  async run(){return this.db.exec(this.sql,this.args||[]);}
  async first(){const r=this.db.exec(this.sql,this.args||[]);return r.rows[0]||null;}
  async all(){const r=this.db.exec(this.sql,this.args||[]);return{results:r.rows};} }
class FakeDB {
  constructor(){this.queue=[];this.meta=new Map();this.local=new Map();
    this.counters=new Map();this.nextId=1;this.failQueueInsert=false;
    this.failMeta=false;this.ambiguous=false;this.ops=0;}
  prepare(sql){return new Stmt(this,sql);}
  exec(sql,a){ this.ops++;
    const done=(changes=0,rows=[])=>({meta:{changes},rows});
    if(sql.startsWith("CREATE TABLE")||sql.startsWith("ALTER TABLE"))return done();
    if(sql.startsWith("INSERT INTO obs_counters")){this.counters.set(a[0],(this.counters.get(a[0])||0)+a[1]);return done(1);}
    if(sql.startsWith("SELECT name,value FROM obs_counters"))return done(0,[...this.counters].map(([name,value])=>({name,value})));
    if(sql.startsWith("INSERT OR IGNORE INTO watchdog_state"))return done(1);
    if(sql==="SELECT v FROM meta WHERE k=?"){if(this.failMeta)throw new Error("meta-down");
      return done(0,this.meta.has(a[0])?[{v:this.meta.get(a[0])}]:[]);}
    if(sql.startsWith("INSERT OR IGNORE INTO meta(k,v) VALUES(?,?)")){if(this.meta.has(a[0]))return done(0);this.meta.set(a[0],String(a[1]));return done(1);}
    if(sql.startsWith("UPDATE meta SET v=? WHERE k=? AND v=?")){if(this.meta.get(a[1])!==String(a[2]))return done(0);this.meta.set(a[1],String(a[0]));return done(1);}
    if(sql.startsWith("INSERT INTO meta")){this.meta.set(a[0],String(a[1]));return done(1);}
    if(sql==="DELETE FROM meta WHERE k=?")return done(this.meta.delete(a[0])?1:0);
    if(sql.startsWith("INSERT OR IGNORE INTO queue")){
      if(this.failQueueInsert)throw new Error("d1-down");
      if(this.queue.some(r=>r.update_id===a[0]))return done(0);
      this.queue.push({id:this.nextId++,update_id:a[0],message_id:a[1],chat_id:a[2],user_id:a[3],payload:a[4],ts:a[5],done:0,status_message_id:null});
      if(this.ambiguous)throw new Error("timeout-ambiguous");
      return done(1);}
    if(sql.startsWith("SELECT payload FROM queue")){const r=this.queue.find(x=>x.update_id===a[0]);return done(0,r?[{payload:r.payload}]:[]);}
    if(sql.startsWith("SELECT done,status_message_id")){const r=this.queue.find(x=>x.update_id===a[0]);return done(0,r?[{done:r.done,status_message_id:r.status_message_id}]:[]);}
    if(sql.startsWith("UPDATE queue SET status_message_id")){const r=this.queue.find(x=>x.update_id===a[1]);if(r)r.status_message_id=a[0];return done(r?1:0);}
    if(sql.startsWith("SELECT COUNT(*) AS c FROM queue WHERE done=0 AND held=1"))return done(0,[{c:0}]);
    if(sql==="SELECT COUNT(*) AS c FROM queue WHERE done=0")return done(0,[{c:this.queue.filter(r=>!r.done).length}]);
    if(sql.startsWith("INSERT OR IGNORE INTO local_commands")){
      if(this.failLocalInsert)throw new Error("d1-down");
      if(this.local.has(a[0]))return done(0);
      this.local.set(a[0],{ts:a[1],state:null,payload:null,attempts:0});return done(1);}
    if(sql.startsWith("UPDATE local_commands SET state='answer_failed'")){
      const r=this.local.get(a[1]);if(r){r.state="answer_failed";r.payload=a[0];r.attempts++;}return done(r?1:0);}
    if(sql.startsWith("SELECT update_id,payload,attempts FROM local_commands"))
      return done(0,[...this.local].filter(([,v])=>v.state==="answer_failed").map(([update_id,v])=>({update_id,payload:v.payload,attempts:v.attempts})));
    if(sql.startsWith("UPDATE local_commands"))return done(1);
    if(sql.startsWith("INSERT INTO visible_receipts")){this.receipts=this.receipts||new Map();const prev=this.receipts.get(a[0]);this.receipts.set(a[0],{update_id:a[0],chat_id:a[1],kind:a[2],state:prev&&prev.receipt_message_id&&!a[4]?prev.state:a[3],receipt_message_id:a[4]??(prev?prev.receipt_message_id:null),receipt_at:a[5]??(prev?prev.receipt_at:null),ts:a[6]});return done(1);}
    if(sql.startsWith("INSERT OR IGNORE INTO owner_codes")){this.codes=this.codes||new Map();if(this.codes.has(a[0]))return done(0);this.codes.set(a[0],{code:a[0],content_hash:a[1],first_update_id:a[2],state:a[3],ts:a[4]});return done(1);}
    if(sql.startsWith("SELECT content_hash,first_update_id,state FROM owner_codes")){const r=(this.codes||new Map()).get(a[0]);return done(0,r?[r]:[]);}
    if(sql.startsWith("UPDATE owner_codes SET state='queued'")){const r=(this.codes||new Map()).get(a[2]);if(r&&r.first_update_id===a[3]){r.state="queued";r.receipt_message_id=a[0];r.receipt_at=a[1];return done(1);}return done(0);}
    if(sql.startsWith("DELETE FROM owner_codes")){const r=(this.codes||new Map()).get(a[0]);if(r&&r.first_update_id===a[1]){this.codes.delete(a[0]);return done(1);}return done(0);}
    throw new Error("unhandled fake SQL: "+sql);
  }
}
class FakeSql {
  constructor(){this.rows=[];}
  exec(sql,...a){ sql=sql.replace(/\s+/g," ").trim();
    const out=(rows,rowsWritten=0)=>Object.assign(rows,{rowsWritten});
    if(sql.startsWith("CREATE TABLE"))return out([]);
    if(sql.startsWith("SELECT hash,state FROM receipts"))return out(this.rows.filter(r=>r.key===a[0]));
    if(sql.startsWith("SELECT COUNT(*) AS c FROM receipts WHERE state IN"))
      return out([{c:this.rows.filter(r=>["inbox","quarantine"].includes(r.state)).length}]);
    if(sql.startsWith("INSERT INTO receipts")){
      this.rows.push({key:a[0],update_id:a[1],hash:a[2],payload:a[3],state:a[4],attempts:0,next_try:a[5],created:a[6],updated:a[7],last_error:null});
      return out([],1);}
    if(sql.startsWith("SELECT COUNT(*) AS c, MIN(created) AS m FROM receipts")){
      const r=this.rows.filter(x=>x.state===a[0]);
      return out([{c:r.length,m:r.length?Math.min(...r.map(x=>x.created)):null}]);}
    if(sql.startsWith("SELECT MIN(next_try) AS m FROM receipts")){
      const r=this.rows.filter(x=>x.state==="inbox");
      return out([{m:r.length?Math.min(...r.map(x=>x.next_try)):null}]);}
    if(sql.startsWith("SELECT key,update_id,hash,payload,attempts,created FROM receipts"))
      return out(this.rows.filter(r=>r.state==="inbox"&&r.next_try<=a[0]).slice(0,50));
    if(sql.startsWith("UPDATE receipts SET state='dead_letter', last_error='hash-conflict'")){
      const r=this.rows.find(x=>x.key===a[1]);if(r){r.state="dead_letter";r.last_error="hash-conflict";}return out([],r?1:0);}
    if(sql.startsWith("UPDATE receipts SET state='quarantine'")){
      const r=this.rows.find(x=>x.key===a[1]);if(r)r.state="quarantine";return out([],r?1:0);}
    if(sql.startsWith("UPDATE receipts SET state='moved', payload=NULL")){
      const r=this.rows.find(x=>x.key===a[1]);if(r){r.state="moved";r.payload=null;r.updated=a[0];}return out([],r?1:0);}
    if(sql.startsWith("UPDATE receipts SET state='dead_letter', attempts=?")){
      const r=this.rows.find(x=>x.key===a[2]);if(r){r.state="dead_letter";r.attempts=a[0];}return out([],r?1:0);}
    if(sql.startsWith("UPDATE receipts SET attempts=?, next_try=?")){
      const r=this.rows.find(x=>x.key===a[3]);if(r){r.attempts=a[0];r.next_try=a[1];}return out([],r?1:0);}
    if(sql.startsWith("UPDATE receipts SET state='inbox', attempts=0")){
      const r=this.rows.find(x=>x.key===a[2]&&x.payload!==null);
      if(r){r.state="inbox";r.attempts=0;r.next_try=a[0];}return out([],r?1:0);}
    if(sql.startsWith("DELETE FROM receipts"))return out([],0);
    if(sql.startsWith("UPDATE receipts SET payload=NULL"))return out([],0);
    if(sql.startsWith("UPDATE receipts SET payload=NULL, state='moved'"))return out([],0);
    throw new Error("unhandled fake receipts SQL: "+sql);
  }
}
function makeEnv(over={}){ _resetSchemaForTests(); baleCalls=[];
  const env={DB:new FakeDB(),BOT_TOKEN:"t",WEBHOOK_SECRET:"w".repeat(40),
    QUEUE_SECRET:"q".repeat(40),ALLOWED_USER_ID:String(OWNER),
    WORKER_URL:"https://staging.example.workers.dev",...over};
  const sql=new FakeSql();
  const hub=new InboxHub({storage:{sql,setAlarm:async()=>{}}},env);
  env._hub=hub; env._sql=sql;
  env.INBOX_HUB={idFromName:()=>"main",get:()=>({fetch:(u,i)=>hub.fetch(new Request(u,i))})};
  return env; }
const upd=(id,text="سلام")=>({update_id:id,message:{message_id:id+1000,
  from:{id:OWNER},chat:{id:OWNER,type:"private"},text}});
const noSmtp=async()=>{throw new Error("no smtp");};

test("inbox mocks x30 each scenario", async () => {
  let checks=0;
  for(let i=0;i<30;i++){ // primary insert down -> fallback receipt
    const env=makeEnv(); env.DB.failQueueInsert=true;
    const r=await durableWebhook(env,upd(1000+i),{smtp:noSmtp});
    assert.equal(r.fallback_inbox,true); assert.equal(env.DB.queue.length,0);
    assert.equal(env._sql.rows.length,1); assert.equal(env._sql.rows[0].state,"inbox"); checks++; }
  for(let i=0;i<30;i++){ // both down -> throw + alert + counter
    const env=makeEnv(); env.DB.failQueueInsert=true; env.INBOX_HUB=null;
    await assert.rejects(()=>durableWebhook(env,upd(2000+i),{smtp:noSmtp}));
    assert.equal(env.DB.counters.get("receipt_both_failed"),1);
    assert.ok(baleCalls.some(u=>u.endsWith("/sendMessage"))); checks++; }
  for(let i=0;i<30;i++){ // local-command primary insert down -> fallback
    const env=makeEnv(); env.DB.failLocalInsert=true;
    const r=await durableWebhook(env,upd(3000+i,"/ping"),{smtp:noSmtp});
    assert.equal(r.fallback_inbox,true); assert.equal(env._sql.rows.length,1); checks++; }
  for(let i=0;i<30;i++){ // ambiguous timeout: inserted + fallback, mover dedupes
    const env=makeEnv(); env.DB.ambiguous=true;
    const u=upd(4000+i);
    const r=await durableWebhook(env,u,{smtp:noSmtp,rawPayload:JSON.stringify(u)});
    assert.equal(r.fallback_inbox,true); assert.equal(env.DB.queue.length,1);
    env.DB.ambiguous=false; await env._hub.alarm();
    assert.equal(env.DB.queue.length,1);
    assert.equal(env._sql.rows[0].state,"moved"); checks++; }
  for(let i=0;i<30;i++){ // duplicate same hash / conflict hash
    const env=makeEnv(); const raw=JSON.stringify(upd(5000+i));
    const hash=await sha256Hex(raw);
    const rec={key:"u:"+(5000+i),update_id:5000+i,hash,payload:raw,state:"inbox"};
    await env._hub.fetch(new Request("https://inbox/receipt",{method:"POST",body:JSON.stringify(rec)}));
    const dup=await (await env._hub.fetch(new Request("https://inbox/receipt",{method:"POST",body:JSON.stringify(rec)}))).json();
    assert.equal(dup.duplicate,true); assert.equal(env._sql.rows.length,1);
    const bad={...rec,hash:"0".repeat(64),payload:raw+" "};
    const conf=await (await env._hub.fetch(new Request("https://inbox/receipt",{method:"POST",body:JSON.stringify(bad)}))).json();
    assert.equal(conf.conflict,true); assert.equal(env._sql.rows[0].state,"dead_letter"); checks++; }
  for(let i=0;i<30;i++){ // mover retry backoff then success
    const env=makeEnv(); env.DB.failQueueInsert=true;
    await durableWebhook(env,upd(6000+i),{smtp:noSmtp});
    await env._hub.alarm();
    assert.equal(env._sql.rows[0].attempts,1);
    assert.ok(env._sql.rows[0].next_try>env._sql.rows[0].created);
    env.DB.failQueueInsert=false; env._sql.rows[0].next_try=0;
    await env._hub.alarm();
    assert.equal(env.DB.queue.length,1); assert.equal(env._sql.rows[0].state,"moved"); checks++; }
  for(let i=0;i<30;i++){ // dead-letter at cap + replay
    const env=makeEnv(); env.DB.failQueueInsert=true;
    await durableWebhook(env,upd(7000+i),{smtp:noSmtp});
    env._sql.rows[0].attempts=49; await env._hub.alarm();
    assert.equal(env._sql.rows[0].state,"dead_letter");
    const rp=await (await env._hub.fetch(new Request("https://inbox/replay",
      {method:"POST",body:JSON.stringify({update_id:7000+i})}))).json();
    assert.equal(rp.replayed,1); assert.equal(env._sql.rows[0].state,"inbox"); checks++; }
  for(let i=0;i<30;i++){ // parse malformed -> quarantine receipt via fetch
    const env=makeEnv();
    const r=await worker.fetch(new Request(
      "https://x/webhook/"+"w".repeat(40),
      {method:"POST",body:"{bad json "+i}),env,{});
    assert.equal(r.status,200);
    assert.equal(env._sql.rows.length,1);
    assert.equal(env._sql.rows[0].state,"quarantine"); checks++; }
  for(let i=0;i<30;i++){ // cap -> dead_letter, not silent drop
    const env=makeEnv();
    for(let k=0;k<1000;k++)env._sql.rows.push({key:"u:"+(900000+k),state:"inbox",created:1,next_try:0,attempts:0});
    const raw=JSON.stringify(upd(8000+i));
    const out=await (await env._hub.fetch(new Request("https://inbox/receipt",
      {method:"POST",body:JSON.stringify({key:"u:"+(8000+i),update_id:8000+i,
        hash:await sha256Hex(raw),payload:raw,state:"inbox"})}))).json();
    assert.equal(out.state,"dead_letter"); checks++; }
  assert.equal(checks,270);
});

test("inbox response p95 + ops cost model", async () => {
  const times=[]; let ops=0;
  for(let i=0;i<300;i++){
    const env=makeEnv(); if(i%2)env.DB.failQueueInsert=true;
    const t0=performance.now();
    await durableWebhook(env,upd(20000+i),{smtp:noSmtp});
    times.push(performance.now()-t0); ops+=env.DB.ops;
  }
  times.sort((a,b)=>a-b);
  const p95=times[Math.floor(times.length*0.95)];
  console.log(`inbox mock p95=${p95.toFixed(2)}ms avgD1ops=${(ops/300).toFixed(1)}`);
  assert.ok(p95<100);
});
