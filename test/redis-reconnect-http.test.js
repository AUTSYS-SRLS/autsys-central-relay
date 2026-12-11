import assert from "node:assert/strict";
import crypto from "node:crypto";
import { spawn } from "node:child_process";
import { createServer, createConnection } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { test } from "node:test";
import { createClient } from "redis";

const REDIS_URL=process.env.AUTSYS_TEST_REDIS_URL;
const ID="eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee";
const SECRET="R".repeat(43);
const CENTRAL="integration-reconnect-central-secret";
const TOKEN="integration-reconnect-token-secret";
const hash=s=>crypto.createHash("sha256").update(s).digest("base64url");
const approvals=JSON.stringify({[ID]:{platform:"ANDROID",binding_sha256:hash(SECRET)}});
const central={authorization:"Bearer "+CENTRAL};
function managerHeaders(){
  const now=Math.floor(Date.now()/1000);
  const payload=Buffer.from(JSON.stringify({installation_id:ID,purpose:"manager-relay",platform:"ANDROID",
    binding_sha256:hash(SECRET),iat:now,exp:now+600})).toString("base64url");
  return {authorization:"Bearer "+payload+"."+crypto.createHmac("sha256",TOKEN).update(payload).digest("base64url"),"x-autsys-binding":SECRET};
}
async function listen(server){
  await new Promise((resolve,reject)=>{
    server.once("error",reject);
    server.listen(0,"127.0.0.1",resolve);
  });
  return server.address().port;
}
async function freePort(){
  const s=createServer();
  const port=await listen(s);
  await new Promise(resolve=>s.close(resolve));
  return port;
}
async function waitFor(fn,timeout=12000){
  const deadline=Date.now()+timeout;
  do {
    if(await fn())return;
    await sleep(50);
  }while(Date.now()<deadline);
  throw new Error("condition_timeout");
}

test("Relay survives two Redis socket outages in the same process, rejects uncommitted operations, preserves and deduplicates messages", {timeout:50000},async t=>{
  if(!REDIS_URL){t.skip("AUTSYS_TEST_REDIS_URL not set");return;}
  const upstream=new URL(REDIS_URL);
  assert.equal(upstream.protocol,"redis:","integration proxy requires plain test Redis");
  const prefix="autsys:relay-mailbox:reconnect-test:"+process.pid+":"+crypto.randomUUID()+":";
  const direct=createClient({url:REDIS_URL,disableOfflineQueue:true});
  direct.on("error",()=>{});
  await direct.connect();
  let online=true, child=null;
  const sockets=new Set();
  const proxy=createServer(client=>{
    if(!online){client.destroy();return;}
    const peer=createConnection({host:upstream.hostname,port:Number(upstream.port||6379)});
    const close=()=>{client.destroy();peer.destroy();};
    for(const s of [client,peer]){
      sockets.add(s);
      s.on("error",close);
      s.on("close",()=>{sockets.delete(s);close();});
    }
    client.pipe(peer);
    peer.pipe(client);
  });
  const drop=()=>{online=false;for(const s of sockets)s.destroy();};
  let output="";
  try{
    const proxyPort=await listen(proxy);
    const redisUrl=new URL(REDIS_URL);
    redisUrl.hostname="127.0.0.1";
    redisUrl.port=String(proxyPort);
    const port=await freePort();
    const base="http://127.0.0.1:"+port;
    const req=async(method,path,body,headers=central)=>{
      const r=await fetch(base+path,{method,headers:{"content-type":"application/json",...headers},
        body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(2500)});
      return {status:r.status,data:await r.json()};
    };
    child=spawn(process.execPath,["server.js"],{
      cwd:process.cwd(),
      env:{...process.env,PORT:String(port),AUTSYS_CENTRAL_RELAY_KEY:CENTRAL,
        AUTSYS_MANAGER_TOKEN_KEY:TOKEN,AUTSYS_MANAGER_BINDINGS_JSON:approvals,
        AUTSYS_MANAGER_BINDING_MODE:"PREAPPROVED",AUTSYS_RELAY_LICENSE_ENFORCEMENT:"OFF",
        AUTSYS_RELAY_MESSAGES_REDIS_URL:redisUrl.toString(),AUTSYS_RELAY_MESSAGES_PREFIX:prefix},
      stdio:["ignore","pipe","pipe"]
    });
    for(const stream of [child.stdout,child.stderr])stream.on("data",chunk=>{output=(output+chunk).slice(-16000);});
    const pid=child.pid;
    const alive=()=>assert.equal(child.exitCode,null,"Relay exited: "+output);
    const health=async status=>{
      alive();
      try{return (await req("GET","/health")).status===status;}catch{return false;}
    };
    await waitFor(()=>health(200));
    for(let cycle=1;cycle<=2;cycle++){
      const e={event_id:"reconnect-event-"+cycle,kind:"manager_heartbeat",payload:{cycle}};
      const c={command_id:"update:reconnect-"+cycle,installation_id:ID,kind:"update_available",payload:{cycle},signature:"test-signature"};
      const laterE={...e,event_id:e.event_id+"-retry"};
      const laterC={...c,command_id:c.command_id+"-retry"};
      assert.equal((await req("POST","/v1/manager/events",e,managerHeaders())).status,202);
      assert.equal((await req("POST","/v1/central/commands",c)).status,202);

      drop();
      await waitFor(()=>health(503));
      // Keep Redis unreachable across several reconnect attempts.
      await sleep(1200);
      assert.equal((await req("GET","/health")).data.ok,false);
      assert.equal((await req("GET","/diag")).status,503);
      assert.equal((await req("GET","/v1/central/events")).status,503);
      assert.equal((await req("GET","/v1/manager/commands",undefined,managerHeaders())).status,503);
      assert.equal((await req("POST","/v1/manager/events",laterE,managerHeaders())).status,503);
      assert.equal((await req("POST","/v1/central/commands",laterC)).status,503);
      assert.equal((await req("POST","/v1/central/events/ack",{event_ids:[e.event_id]})).status,503);
      assert.equal((await req("POST","/v1/central/commands/ack",{command_ids:[c.command_id]})).status,503);
      alive();

      online=true;
      await waitFor(()=>health(200));
      assert.equal(child.pid,pid);
      alive();
      const getEvents=()=>req("GET","/v1/central/events");
      const getCommands=()=>req("GET","/v1/manager/commands",undefined,managerHeaders());
      assert.deepEqual((await getEvents()).data.items.map(x=>x.event_id),[e.event_id]);
      assert.deepEqual((await getCommands()).data.items.map(x=>x.command_id),[c.command_id]);
      assert.equal((await req("POST","/v1/manager/events",e,managerHeaders())).status,200);
      assert.equal((await req("POST","/v1/central/commands",c)).status,200);
      assert.equal((await req("POST","/v1/manager/events",laterE,managerHeaders())).status,202);
      assert.equal((await req("POST","/v1/central/commands",laterC)).status,202);
      assert.equal((await req("POST","/v1/manager/events",laterE,managerHeaders())).status,200);
      assert.equal((await req("POST","/v1/central/commands",laterC)).status,200);
      assert.deepEqual((await getEvents()).data.items.map(x=>x.event_id),[e.event_id,laterE.event_id]);
      assert.deepEqual((await getCommands()).data.items.map(x=>x.command_id),[c.command_id,laterC.command_id]);
      assert.equal((await req("POST","/v1/central/events/ack",{event_ids:[e.event_id,laterE.event_id]})).data.removed,2);
      assert.equal((await req("POST","/v1/central/commands/ack",{command_ids:[c.command_id,laterC.command_id]})).data.removed,2);
      assert.equal((await getEvents()).data.items.length,0);
      assert.equal((await getCommands()).data.items.length,0);
      assert.equal((await req("GET","/diag")).status,200);
    }
    assert.ok(output.includes("MAILBOX_REDIS_RECONNECTING"),"no reconnect event observed");
  }finally{
    if(child&&child.exitCode===null&&child.signalCode===null){
      const exited=new Promise(resolve=>child.once("exit",resolve));
      child.kill();
      await Promise.race([exited,sleep(2000)]);
      if(child.exitCode===null&&child.signalCode===null)child.kill("SIGKILL");
    }
    drop();
    if(proxy.listening)await new Promise(resolve=>proxy.close(resolve));
    const keys=await direct.keys(prefix+"*");
    if(keys.length)await direct.del(keys);
    await direct.quit();
  }
});
