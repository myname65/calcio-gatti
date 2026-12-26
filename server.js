const http=require('http'),fs=require('fs'),peers={},streams=new Map();
const types={'index.html':'text/html; charset=utf-8','manifest.json':'application/manifest+json','sw.js':'text/javascript','icon.png':'image/png'};
const send=m=>{for(const r of streams.values())if(r.writableLength<65536)r.write('data: '+JSON.stringify(m)+'\n\n')};
setInterval(()=>{for(const r of streams.values())r.write(':\n\n')},15000);
http.createServer((q,r)=>{
 const u=new URL(q.url,'http://x'),id=u.searchParams.get('id');
 if(u.pathname==='/e'){r.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache','X-Accel-Buffering':'no'});r.write('\n');streams.set(id,r);for(const k in peers)r.write('data: '+JSON.stringify({id:k,p:peers[k]})+'\n\n');
  return q.on('close',()=>{if(streams.get(id)===r){streams.delete(id);delete peers[id];send({gone:id})}})}
 if(u.pathname==='/p'&&q.method==='POST'){let b='';q.on('data',d=>{b+=d;if(b.length>8192)q.destroy()});return q.on('end',()=>{try{if(streams.has(id)){peers[id]=JSON.parse(b);send({id,p:peers[id]})}}catch{}r.end()})}
 const f=u.pathname.slice(1)||'index.html';
 if(!types[f]){r.writeHead(404);return r.end()}
 r.writeHead(200,{'Content-Type':types[f]});fs.createReadStream(__dirname+'/'+f).pipe(r)
}).listen(process.env.PORT||3000,()=>console.log('Gioco su http://localhost:'+(process.env.PORT||3000)));
