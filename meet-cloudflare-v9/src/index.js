import {DurableObject} from 'cloudflare:workers';
export default {async fetch(req,env){
  const u=new URL(req.url);
  if(u.pathname==='/ws'||u.pathname==='/who')return env.ROOMS.get(env.ROOMS.idFromName((u.searchParams.get('room')||'').slice(0,40))).fetch(req);
  if(u.pathname==='/ice'){
    const stun=[{urls:'stun:stun.cloudflare.com:3478'}];
    if(!env.TURN_KEY_ID||!env.TURN_API_TOKEN)return Response.json(stun);
    const r=await fetch(`https://rtc.live.cloudflare.com/v1/turn/keys/${env.TURN_KEY_ID}/credentials/generate-ice-servers`,{method:'POST',headers:{Authorization:'Bearer '+env.TURN_API_TOKEN,'Content-Type':'application/json'},body:'{"ttl":86400}'});
    return Response.json(r.ok?(await r.json()).iceServers:stun);
  }
  return env.ASSETS?env.ASSETS.fetch(req):new Response(null,{status:404});
}};
const send=(ws,m)=>{try{ws.send(JSON.stringify(m))}catch{}};
export class Room extends DurableObject{
  constructor(ctx,env){super(ctx,env);ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping','pong'))}
  async fetch(req){
    if(new URL(req.url).pathname==='/who'){
      const names=this.ctx.getWebSockets().map(w=>w.deserializeAttachment()).filter(Boolean).map(a=>a.name);
      return Response.json(names,{headers:{'Cache-Control':'no-store'}});
    }
    if(req.headers.get('Upgrade')!=='websocket')return new Response(null,{status:426});
    const [client,server]=Object.values(new WebSocketPair());this.ctx.acceptWebSocket(server);
    return new Response(null,{status:101,webSocket:client});
  }
  others(ws){return this.ctx.getWebSockets().filter(w=>w!==ws&&w.deserializeAttachment())}
  webSocketMessage(ws,data){
    let m;try{m=JSON.parse(data)}catch{return}
    const me=ws.deserializeAttachment(),list=this.others(ws);
    if(m.type==='join'&&!me){
      if(list.length>=8){send(ws,{type:'full'});return ws.close(1000)}
      const id=crypto.randomUUID(),name=String(m.name).slice(0,30);
      // фото не храним в attachment (лимит размера), участники шлют его друг другу
      ws.serializeAttachment({id,name,state:m.state});
      send(ws,{type:'peers',peers:list.map(w=>w.deserializeAttachment())});
      list.forEach(w=>send(w,{type:'joined',peer:{id,name,state:m.state}}));return;
    }
    if(!me)return;
    if(m.type==='state'){ws.serializeAttachment({...me,state:m.state});list.forEach(w=>send(w,{type:'state',from:me.id,state:m.state}))}
    else if(['react','sound','hand','season'].includes(m.type)&&m.data!=null)list.forEach(w=>send(w,{type:m.type,from:me.id,data:String(m.data).slice(0,12)}))
    else if(m.type==='wb'&&typeof m.data==='string'&&m.data.length<300000)list.forEach(w=>send(w,{type:'wb',from:me.id,data:m.data}))
    else if(['signal','mute','ask','avatar','wbto'].includes(m.type)){const t=list.find(w=>w.deserializeAttachment().id===m.to);if(t)send(t,{type:m.type,from:me.id,data:m.data})}
  }
  webSocketClose(ws){this.gone(ws);try{ws.close(1000)}catch{}}
  webSocketError(ws){this.gone(ws)}
  gone(ws){const me=ws.deserializeAttachment();if(me)this.others(ws).forEach(w=>send(w,{type:'left',id:me.id}))}
}
