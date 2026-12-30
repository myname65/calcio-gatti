const http=require('http'),fs=require('fs'),crypto=require('crypto'),rooms=new Map(),all=new Set();
const types={'index.html':'text/html; charset=utf-8','manifest.json':'application/manifest+json','sw.js':'text/javascript','icon.png':'image/png'};
function frame(text,op=1){const d=Buffer.from(text),n=d.length,h=n<126?Buffer.from([128|op,n]):n<65536?Buffer.from([128|op,126,n>>8,n&255]):null;return h&&Buffer.concat([h,d])}
function send(socks,m,from){const f=frame(JSON.stringify(m));if(!f)return;for(const[id,s]of socks)if(id!==from&&(m.gone||s.writableLength<(m.p&&m.p.s?3000:16000)))s.write(f)}
const users=new Map();
const server=http.createServer((q,r)=>{
 if(q.method==='POST'&&q.url==='/f'){let b='';q.on('data',d=>{b+=d;if(b.length>2000)q.destroy()});return q.on('end',()=>{const out={};try{const m=JSON.parse(b);if(users.size<5000)users.set(String(m.id),{n:String(m.n).slice(0,10),r:String(m.r||'').slice(0,4),t:Date.now()});for(const k of m.f.slice(0,50)){const u=users.get(k);if(u)out[k]={n:u.n,r:u.r,on:Date.now()-u.t<12000}}}catch{}r.end(JSON.stringify(out))})}
 const f=new URL(q.url,'http://x').pathname.slice(1)||'index.html';
 if(!types[f]){r.writeHead(404);return r.end()}
 r.writeHead(200,{'Content-Type':types[f],'Cache-Control':'no-cache'});fs.createReadStream(__dirname+'/'+f).pipe(r)
});
server.on('upgrade',(q,s)=>{
 const key=q.headers['sec-websocket-key'],id=new URL(q.url,'http://x').searchParams.get('id');
 const code=new URL(q.url,'http://x').searchParams.get('room')||'';
 if(!key||!id)return s.destroy();
 const accept=crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
 s.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
 s.setNoDelay(true);if(!rooms.has(code))rooms.set(code,{peers:{},socks:new Map()});
 const {peers,socks}=rooms.get(code);socks.set(id,s);all.add(s);
 for(const k in peers)s.write(frame(JSON.stringify({id:k,p:peers[k]})));
 let buf=Buffer.alloc(0);
 s.on('data',d=>{
  buf=Buffer.concat([buf,d]);if(buf.length>500000)return s.destroy();
  while(buf.length>=6){
   let n=buf[1]&127,o=2;if(n===126){if(buf.length<8)return;n=buf.readUInt16BE(2);o=4}else if(n===127)return s.destroy();
   if(buf.length<o+4+n)return;
   const op=buf[0]&15,mask=buf.subarray(o,o+4),data=Buffer.from(buf.subarray(o+4,o+4+n));
   for(let i=0;i<n;i++)data[i]^=mask[i&3];
   buf=buf.subarray(o+4+n);
   if(op===8)return s.end();
   if(op===9)s.write(frame(data,10));
   if(op===1)try{peers[id]=JSON.parse(data);send(socks,{id,p:peers[id]},id)}catch{}
  }
 });
 const bye=()=>{if(socks.get(id)===s){socks.delete(id);delete peers[id];send(socks,{gone:id});if(!socks.size)rooms.delete(code)}all.delete(s)};
 s.on('close',bye);s.on('end',()=>s.end());s.on('error',()=>s.destroy())
});
setInterval(()=>{for(const s of all)s.write(Buffer.from([137,0]))},15000);
server.listen(process.env.PORT||3000,()=>console.log('Gioco online sulla porta '+(process.env.PORT||3000)));
