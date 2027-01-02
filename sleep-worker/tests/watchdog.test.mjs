import test from "node:test";
import assert from "node:assert/strict";
import { watchdogTick, watchdogTrigger, classifyDeliveryError,
         readCounters } from "../watchdog.js";
import { handleWebhookUpdate, _resetSchemaForTests } from "../worker.js";

const EXPECTED = "https://staging.example.workers.dev/webhook/SECRETVALUE";
const N = 30;

class FakeDB {
  constructor(){ this.counters=new Map(); this.wd=null; this.queue=[]; this.meta=new Map(); this.local=new Set(); this.nextId=1; this.failInsert=false; }
  prepare(sql){ const db=this; return { args:[], bind(...a){this.args=a;return this;},
    async run(){return db.exec(sql.replace(/\s+/g," ").trim(),this.args);},
    async first(){const r=db.exec(sql.replace(/\s+/g," ").trim(),this.args);return r.rows[0]||null;},
    async all(){const r=db.exec(sql.replace(/\s+/g," ").trim(),this.args);return{results:r.rows};} }; }
  exec(sql,a){ const done=(changes=0,rows=[])=>({meta:{changes},rows});
    if(sql.startsWith("CREATE TABLE")||sql.startsWith("ALTER TABLE")) return done();
    if(sql.startsWith("INSERT OR IGNORE INTO watchdog_state")){ if(!this.wd)this.wd={generation:0,lease_until:0,lease_owner:null,attempts:"[]",cooldown_until:0,circuit_open_until:0,backlog_streak:0,last_trigger:null,last_result:null,last_check_at:0,pending_before:null,pending_after:null,last_pending:null,bypass_attempt_at:0,stale_alert_at:0}; return done(1);}
    if(sql.startsWith("INSERT INTO obs_counters")){this.counters.set(a[0],(this.counters.get(a[0])||0)+a[1]);return done(1);}
    if(sql.startsWith("SELECT name,value FROM obs_counters"))return done(0,[...this.counters].map(([name,value])=>({name,value})));
    if(sql.startsWith("SELECT generation,lease_until"))return done(0,this.wd?[{...this.wd}]:[]);
    if(sql.startsWith("UPDATE watchdog_state SET backlog_streak")){this.wd.backlog_streak=a[0];this.wd.last_check_at=a[1];this.wd.last_error_date=a[2];this.wd.last_error_category=a[3];return done(1);}
    if(sql.startsWith("UPDATE watchdog_state SET circuit_open_until")){this.wd.circuit_open_until=a[0];this.wd.last_trigger=a[1];this.wd.last_result="circuit-open";this.wd.last_check_at=a[2];this.wd.last_pending=a[3];return done(1);}
    if(sql.startsWith("UPDATE watchdog_state SET last_check_at")){this.wd.last_check_at=a[0];this.wd.last_result=a[1];this.wd.last_trigger=a[2];this.wd.last_pending=a[3];return done(1);}
    if(sql.startsWith("UPDATE watchdog_state SET stale_alert_at")){this.wd.stale_alert_at=a[0];return done(1);}
    if(sql.startsWith("UPDATE watchdog_state SET lease_until=?, lease_owner=?")){if(this.wd.lease_until>a[2])return done(0);this.wd.lease_until=a[0];this.wd.lease_owner=a[1];this.wd.generation++;return done(1);}
    if(sql.startsWith("UPDATE watchdog_state SET attempts=?")){if(this.wd.lease_owner!==a[5]||this.wd.generation!==a[6])return done(0);Object.assign(this.wd,{attempts:a[0],cooldown_until:a[1],last_trigger:a[2],pending_before:a[3],bypass_attempt_at:a[4]});return done(1);}
    if(sql.startsWith("UPDATE watchdog_state SET lease_until=0")){if(this.wd.lease_owner!==a[8])return done(0);Object.assign(this.wd,{lease_until:0,lease_owner:null,attempts:a[0],cooldown_until:a[1],last_trigger:a[2],last_result:a[3],pending_before:a[4],pending_after:a[5],last_check_at:a[6],last_pending:a[7]});return done(1);}
    if(sql==="SELECT v FROM meta WHERE k=?")return done(0,this.meta.has(a[0])?[{v:this.meta.get(a[0])}]:[]);
    if(sql.startsWith("INSERT OR IGNORE INTO meta(k,v) VALUES(?,?)")){if(this.meta.has(a[0]))return done(0);this.meta.set(a[0],String(a[1]));return done(1);}
    if(sql.startsWith("UPDATE meta SET v=? WHERE k=? AND v=?")){if(this.meta.get(a[1])!==String(a[2]))return done(0);this.meta.set(a[1],String(a[0]));return done(1);}
    if(sql.startsWith("INSERT INTO meta")){this.meta.set(a[0],String(a[1]));return done(1);}
    if(sql==="DELETE FROM meta WHERE k=?")return done(this.meta.delete(a[0])?1:0);
    if(sql.startsWith("INSERT OR IGNORE INTO queue")){ if(this.failInsert) throw new Error("d1 down");
      if(this.queue.some(r=>r.update_id===a[0]))return done(0);
      this.queue.push({id:this.nextId++,update_id:a[0],message_id:a[1],chat_id:a[2],user_id:a[3],payload:a[4],ts:a[5],done:0,status_message_id:777});return done(1);}
    if(sql.startsWith("SELECT done,status_message_id")){const r=this.queue.find(x=>x.update_id===a[0]);return done(0,r?[{done:r.done,status_message_id:r.status_message_id}]:[]);}
    if(sql.startsWith("SELECT COUNT(*) AS c FROM queue WHERE done=0"))return done(0,[{c:this.queue.filter(r=>!r.done).length}]);
    if(sql.startsWith("INSERT INTO visible_receipts")){this.receipts=this.receipts||new Map();const prev=this.receipts.get(a[0]);this.receipts.set(a[0],{update_id:a[0],chat_id:a[1],kind:a[2],state:prev&&prev.receipt_message_id&&!a[4]?prev.state:a[3],receipt_message_id:a[4]??(prev?prev.receipt_message_id:null),receipt_at:a[5]??(prev?prev.receipt_at:null),ts:a[6]});return done(1);}
    if(sql.startsWith("INSERT OR IGNORE INTO owner_codes")){this.codes=this.codes||new Map();if(this.codes.has(a[0]))return done(0);this.codes.set(a[0],{code:a[0],content_hash:a[1],first_update_id:a[2],state:a[3],ts:a[4]});return done(1);}
    if(sql.startsWith("SELECT content_hash,first_update_id,state FROM owner_codes")){const r=(this.codes||new Map()).get(a[0]);return done(0,r?[r]:[]);}
    if(sql.startsWith("UPDATE owner_codes SET state='queued'")){const r=(this.codes||new Map()).get(a[2]);if(r&&r.first_update_id===a[3]){r.state="queued";r.receipt_message_id=a[0];r.receipt_at=a[1];return done(1);}return done(0);}
    if(sql.startsWith("DELETE FROM owner_codes")){const r=(this.codes||new Map()).get(a[0]);if(r&&r.first_update_id===a[1]){this.codes.delete(a[0]);return done(1);}return done(0);}
    throw new Error("unhandled "+sql);
  }
}
function env(){ _resetSchemaForTests(); return { DB:new FakeDB(),
  WEBHOOK_WATCHDOG_ENABLED:"1", ALLOWED_USER_ID:"424242",
  WORKER_URL:"https://staging.example.workers.dev",
  WEBHOOK_SECRET:"x".repeat(40) }; }
function deps(info, now=100000, armImpl){ let arms=0; const d={
  now, expectedUrl:EXPECTED, lastWebhookAt:now-10000,
  getInfo: async()=> typeof info==="function"?info(arms):info,
  arm: async()=>{arms++; return armImpl?armImpl(arms):"armed";},
  alert: async()=>{}, get arms(){return arms;} }; return d; }
const match=(pending=0,extra={})=>({url:EXPECTED,pending_update_count:pending,...extra});

test("disabled gate: no check, no arm x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); e.WEBHOOK_WATCHDOG_ENABLED="0";
    const d=deps({url:"",pending_update_count:0});
    assert.equal((await watchdogTick(e,d)).result,"disabled"); assert.equal(d.arms,0);} });

test("silence/age alone never triggers x30 (60 checks each)", async()=>{
  for(let i=0;i<N;i++){ const e=env(); const d=deps(match(0));
    for(let c=0;c<60;c++) assert.equal((await watchdogTick(e,{...d,now:100000+c*60})).result,"no-trigger");
    assert.equal(d.arms,0);} });

test("mismatch and missing with pending=0: exactly one attempt x30", async()=>{
  for(const url of ["https://other.example/hook",""]) for(let i=0;i<N;i++){
    const e=env(); let cur={url,pending_update_count:0};
    const d=deps(()=>cur,100000,()=>{cur=match(0);return "armed";});
    const r=await watchdogTick(e,d); assert.equal(r.result,"rearmed");
    assert.equal(r.pending_before,0); assert.equal(d.arms,1);} });

test("pending is record-only: backlog never arms x30 (10 checks each)", async()=>{
  for(let i=0;i<N;i++){ const e=env(); let cur=match(3);
    const d=deps(()=>cur,100000,()=>{cur=match(3);return "armed";});
    for(let c=0;c<10;c++){
      const r=await watchdogTick(e,{...d,now:100000+c*60});
      assert.equal(r.result,"no-trigger"); assert.equal(r.pending,3); }
    assert.equal(d.arms,0);
    assert.equal(e.DB.wd.last_pending,3); // recorded, not a trigger
    assert.equal(e.DB.wd.backlog_streak,10); } });

test("delivery error + pending never arms (record-only) x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); const now=100000;
    let cur=match(2,{last_error_date:now-30,last_error_message:"Connection timed out"});
    const d=deps(()=>cur,now,()=>{cur=match(2);return "armed";});
    for(let c=0;c<5;c++)
      assert.equal((await watchdogTick(e,{...d,now:now+c*60})).result,"no-trigger");
    assert.equal(d.arms,0);
    assert.equal(e.DB.wd.last_pending,2); } });

test("our-endpoint error never triggers x30; stale error never x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); const now=100000;
    const d=deps(match(2,{last_error_date:now-30,last_error_message:"403 Forbidden"}),now);
    // first check: our error -> no trigger; streak grows but that is backlog rule
    assert.equal((await watchdogTick(e,d)).result,"no-trigger"); assert.equal(d.arms,0);
    const e2=env(); const d2=deps(match(2,{last_error_date:now-10000,last_error_message:"timeout"}),now);
    assert.equal((await watchdogTick(e2,d2)).result,"no-trigger"); } });

test("cooldown: proven missing bypasses exactly once, then cooldown x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); let cur={url:"",pending_update_count:0};
    const d=deps(()=>cur,100000,()=>{cur={url:"",pending_update_count:0};return "armed";});
    assert.equal((await watchdogTick(e,d)).result,"rearm-failed");
    // proven missing inside cooldown: exactly one immediate attempt
    assert.equal((await watchdogTick(e,{...d,now:100120})).result,"rearm-failed");
    assert.equal(d.arms,2);
    // second bypass in same window blocked by cooldown
    assert.equal((await watchdogTick(e,{...d,now:100180})).result,"cooldown");
    assert.equal(d.arms,2);
    const c=await readCounters(e); assert.equal(c.rearm_cooldown_bypass,1);} });

test("cooldown: proven mismatch bypasses once within 3/hour cap x30", async()=>{
  for(let i=0;i<N;i++){ const e=env();
    let cur={url:"https://other.example/hook",pending_update_count:0};
    const d=deps(()=>cur,100000,()=>{cur=match(0);return "armed";});
    assert.equal((await watchdogTick(e,d)).result,"rearmed"); // attempt 1, cooldown
    cur={url:"https://other.example/hook",pending_update_count:0};
    assert.equal((await watchdogTick(e,{...d,now:100060})).result,"rearmed");
    assert.equal(d.arms,2); // immediate bypass, still <=3/hour
    cur={url:"https://other.example/hook",pending_update_count:0};
    assert.equal((await watchdogTick(e,{...d,now:100120})).result,"cooldown");
    assert.equal(d.arms,2);} });

test("pending after rearm does not retrigger in cooldown x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); let cur={url:"",pending_update_count:0};
    const d=deps(()=>cur,100000,()=>{cur=match(5);return "armed";});
    assert.equal((await watchdogTick(e,d)).result,"rearmed");
    cur=match(5,{last_error_date:100030,last_error_message:"timeout"});
    assert.equal((await watchdogTick(e,{...d,now:100060})).result,
      "no-trigger"); assert.equal(d.arms,1);
    assert.equal(e.DB.wd.last_pending,5);} });

test("every tick persists result incl info-failed; stale>180 alert x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); let alerts=0;
    const d=deps(null,100000); d.alert=async()=>{alerts++;};
    assert.equal((await watchdogTick(e,d)).result,"info-failed");
    assert.equal(e.DB.wd.last_check_at,100000);
    assert.equal(e.DB.wd.last_result,"info-failed");
    // next tick 181s later: stale alert once, result still persisted
    assert.equal((await watchdogTick(e,{...d,now:100181})).result,"info-failed");
    assert.equal(alerts,1); assert.equal(e.DB.wd.stale_alert_at,100181);
    assert.equal(e.DB.wd.last_check_at,100181);
    // immediate next tick: no second stale alert
    await watchdogTick(e,{...d,now:100241}); assert.equal(alerts,1);
    const c=await readCounters(e); assert.equal(c.watchdog_stale_alerts,1);
    assert.equal(c.watchdog_info_failed,3);} });
test("no-trigger tick persists result+pending x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); const d=deps(match(0),100000);
    assert.equal((await watchdogTick(e,d)).result,"no-trigger");
    assert.equal(e.DB.wd.last_result,"no-trigger");
    assert.equal(e.DB.wd.last_check_at,100000);
    assert.equal(e.DB.wd.last_pending,0);} });

test("max 3/hour then circuit opens, one alert x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); let alerts=0;
    const d=deps({url:"",pending_update_count:1},100000,()=>"fail:boom");
    d.alert=async(e,t)=>{if(t.includes("متوقف"))alerts++;};
    for(const t of [100000,100360,100720])
      assert.equal((await watchdogTick(e,{...d,now:t})).result,"rearm-failed");
    assert.equal((await watchdogTick(e,{...d,now:101080})).result,"circuit-open");
    assert.equal((await watchdogTick(e,{...d,now:101140})).result,"circuit-open");
    assert.equal(d.arms,3); assert.equal(alerts,1);
    const c=await readCounters(e); assert.equal(c.circuit_opened,1);} });

test("single-flight: 30 concurrent ticks, exactly one arm", async()=>{
  const e=env(); let cur={url:"",pending_update_count:0};
  const d=deps(()=>cur,100000,async()=>{ await new Promise(r=>setTimeout(r,20));
    cur=match(0); return "armed";});
  const rs=await Promise.all(Array.from({length:N},(_,i)=>
    watchdogTick(e,{...d,owner:"wd-"+i})));
  assert.equal(rs.filter(r=>r.result==="rearmed").length,1);
  assert.equal(d.arms,1); assert.equal(e.DB.wd.generation,1); });

test("generation monotonic across rearms x30", async()=>{
  const e=env(); let cur={url:"",pending_update_count:0};
  const d=deps(()=>cur,100000,()=>{cur=match(0);return "armed";});
  for(let i=0;i<N;i++){ cur={url:"",pending_update_count:0};
    const r=await watchdogTick(e,{...d,now:100000+i*3600});
    assert.equal(r.generation,i+1);} });

test("counters exact + no secret/url in state x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); let cur={url:"",pending_update_count:0};
    const d=deps(()=>cur,100000,()=>{cur=match(0);return "armed";});
    await watchdogTick(e,d);
    const c=await readCounters(e);
    assert.equal(c.watchdog_checks,1); assert.equal(c.rearm_attempts,1);
    assert.equal(c.rearm_success,1); assert.equal(c.trigger_url_missing,1);
    assert.ok(!JSON.stringify(e.DB.wd).includes("SECRETVALUE"));
    assert.ok(!JSON.stringify(c).includes("SECRETVALUE")); } });

test("trigger table: age/pending/error are not inputs", ()=>{
  assert.equal(watchdogTrigger({urlState:"match",pending:99,backlogStreak:99,
    deliveryError:{fresh:true,ours:false}}),null);
  assert.equal(watchdogTrigger({urlState:"unknown",pending:99}),null);
  assert.equal(watchdogTrigger({urlState:"missing",pending:0}),"url-missing");
  assert.equal(watchdogTrigger({urlState:"mismatch",pending:99}),"url-mismatch");
  assert.equal(classifyDeliveryError({last_error_date:100,last_error_message:"429"},120,0).ours,true);
});

test("ack only after durable insert; insert failure throws (500/redeliver) x30", async()=>{
  globalThis.fetch=async()=>({ok:true,status:200,json:async()=>({ok:true,result:{message_id:1}})});
  for(let i=0;i<N;i++){ const e=env(); e.DB.failInsert=true;
    e.DB.meta.set("relay_mode","0");
    await assert.rejects(()=>handleWebhookUpdate(e,{update_id:5000+i,
      message:{message_id:1,chat:{id:424242},from:{id:424242},text:"hi"}}));
    assert.equal(e.DB.queue.length,0);} });

test("dedupe survives restart (same D1, fresh isolate state) x30", async()=>{
  globalThis.fetch=async()=>({ok:true,status:200,json:async()=>({ok:true,result:{message_id:1}})});
  for(let i=0;i<N;i++){ const e=env(); e.DB.meta.set("relay_mode","0");
    const upd={update_id:9000+i,message:{message_id:2,chat:{id:424242},
      from:{id:424242},text:"hi"}};
    const a=await handleWebhookUpdate(e,upd);
    _resetSchemaForTests(); // simulated restart; D1 rows persist
    const b=await handleWebhookUpdate(e,upd);
    assert.equal(a.queued,true); assert.equal(b.duplicate,true);
    assert.equal(e.DB.queue.length,1);
    const c=await readCounters(e);
    assert.equal(c.webhook_accepted,1); assert.equal(c.webhook_duplicate,1);} });

test("attempt persisted before arm; stale lease zero arm x30", async()=>{
  for(let i=0;i<N;i++){ const e=env(); let cur={url:"",pending_update_count:0};
    let seenAttempts=null;
    const d=deps(()=>cur,100000,()=>{ seenAttempts=JSON.parse(e.DB.wd.attempts);
      cur=match(0); return "armed";});
    assert.equal((await watchdogTick(e,d)).result,"rearmed");
    assert.deepEqual(seenAttempts,[100000]); }
  for(let i=0;i<N;i++){ const e=env();
    const d=deps({url:"",pending_update_count:0},100000);
    d.beforeArm=async()=>{ e.DB.wd.lease_until=99999; }; // expired/stolen
    const r=await watchdogTick(e,d);
    assert.equal(r.result,"stale-lease"); assert.equal(d.arms,0);
    assert.deepEqual(JSON.parse(e.DB.wd.attempts),[100000]); } });

test("getWebhookInfo failure: zero blind arm x30", async()=>{
  for(let i=0;i<N;i++){ const e=env();
    const d=deps(null,100000);
    assert.equal((await watchdogTick(e,d)).result,"info-failed");
    assert.equal(d.arms,0); } });
