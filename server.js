const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,'index.html');
const GRACE=90000; // ennyi ideig marad meg a hely, ha a kapcsolat megszakad
const rooms=new Map(); // szoba -> Map(játékos -> {ws,p,timer})
const server=http.createServer((q,r)=>{
  if(q.url.startsWith('/szobak')){r.writeHead(200,{'content-type':'application/json','cache-control':'no-store'});return r.end(JSON.stringify([...rooms].filter(([n])=>n).map(([nev,m])=>({nev,db:m.size}))))}
  r.writeHead(200,{'content-type':'text/html; charset=utf-8'});fs.createReadStream(page).pipe(r);
});
const wss=new WebSocketServer({server,maxPayload:2048});
function send(m){
  const list=[...m].map(([peer,e])=>({peer,presence:e.p}));
  for(const [you,e] of m)if(e.ws.readyState===1)e.ws.send(JSON.stringify({you,list}));
}
function drop(name,id){
  const m=rooms.get(name);if(!m||!m.has(id))return;
  clearTimeout(m.get(id).timer);m.delete(id);
  if(m.size)send(m);else rooms.delete(name);
}
wss.on('connection',(ws,req)=>{
  const q=new URL(req.url,'http://x').searchParams,name=q.get('szoba')||'',id=q.get('id')||String(Math.random());
  if(!rooms.has(name))rooms.set(name,new Map());
  const m=rooms.get(name),old=m.get(id),e={ws,p:old?old.p:{}};
  if(old){clearTimeout(old.timer);old.ws.terminate()}
  m.set(id,e);send(m);ws.alive=true;
  ws.on('pong',()=>ws.alive=true);
  ws.on('message',d=>{ws.alive=true;try{const v=JSON.parse(d);if(v.bye)return drop(name,id);if(m.get(id)===e){e.p=v;send(m)}}catch{}});
  ws.on('close',()=>{if(m.get(id)===e)e.timer=setTimeout(()=>drop(name,id),GRACE)});
  ws.on('error',()=>{});
});
setInterval(()=>{for(const c of wss.clients){if(!c.alive){c.terminate();continue}c.alive=false;c.ping()}},30000);
server.listen(process.env.PORT||3000,()=>console.log('http://localhost:'+(process.env.PORT||3000)));
