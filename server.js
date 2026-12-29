const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,'index.html');
const server=http.createServer((q,r)=>{r.writeHead(200,{'content-type':'text/html; charset=utf-8'});fs.createReadStream(page).pipe(r)});
const wss=new WebSocketServer({server,maxPayload:2048});
const rooms=new Map();let next=1;
function send(set){const list=[...set].map(c=>({peer:c.id,presence:c.p}));for(const c of set)if(c.readyState===1)c.send(JSON.stringify({you:c.id,list}))}
wss.on('connection',(ws,req)=>{
  const name=new URL(req.url,'http://x').searchParams.get('szoba')||'';
  if(!rooms.has(name))rooms.set(name,new Set());
  const set=rooms.get(name);ws.id=String(next++);ws.p={};set.add(ws);send(set);
  ws.on('message',m=>{try{ws.p=JSON.parse(m);send(set)}catch{}});
  ws.on('close',()=>{set.delete(ws);if(set.size)send(set);else rooms.delete(name)});
  ws.on('error',()=>{});ws.alive=true;ws.on('pong',()=>ws.alive=true);
});
setInterval(()=>{for(const c of wss.clients){if(!c.alive){c.terminate();continue}c.alive=false;c.ping()}},10000);
server.listen(process.env.PORT||3000,()=>console.log('http://localhost:'+(process.env.PORT||3000)));
