// Seerunde · ein Prozess für genau eine Viererlobby.
// Außer dem kurzlebigen Verbindungsnachweis und dem letzten Bewegungsbild
// hält dieser Dienst keinen Zustand. Die Platzvergabe bleibt im Spiel.
import {createServer} from 'node:http';
import {pathToFileURL} from 'node:url';
import {WebSocketServer, WebSocket} from 'ws';

const lobby=process.env.LOBBY_URL;
export function serverStart({test=false}={}){
 const akt=new Map();
 const pool=new WebSocketServer({noServer:true,clientTracking:true,maxPayload:128,perMessageDeflate:false});
 const http=createServer((req,res)=>{
  res.setHeader('Cache-Control','no-store');
  if(req.method!=='GET'||!['/','/healthz'].includes(req.url)){res.writeHead(404);res.end();return}
  res.setHeader('Content-Type','application/json');res.end(JSON.stringify({service:'Seerunde',protocol:1}));
 });
 http.on('upgrade',(req,socket,head)=>{
  if(!['/bewegung','/ping'].includes(req.url)||pool.clients.size>=20||req.headers.origin){socket.destroy();return}
  socket.setNoDelay(true);
  pool.handleUpgrade(req,socket,head,ws=>pool.emit('connection',ws,req));
 });
 let pruefungen=0;
 pool.on('connection',(ws,req)=>{
  ws.on('error',()=>ws.terminate());
  let platz=-1,marke,proof,letztes=Date.now(),fenster=letztes,n=0,aktiv=false,prueft=false;
  const ende=setTimeout(()=>ws.terminate(),8000);
  const raus=()=>ws.terminate();
  let auffrischung;
  ws.on('close',()=>{
   if(akt.get(platz)===ws)akt.delete(platz);
   clearTimeout(ende);clearInterval(auffrischung);
  });
  async function pruefen(){
   if(prueft||pruefungen>=8)return raus();
   prueft=true;pruefungen++;
   try{
    const r=await fetch(test?'http://127.0.0.1:39172/api/bewegung':lobby,{
     method:'POST',headers:{'Content-Type':'application/json'},redirect:'error',
     body:JSON.stringify({platz,proof}),signal:AbortSignal.timeout(3800)
    });
    if(!r.ok)return raus();
    const a=await r.json();
    if(ws.readyState!==WebSocket.OPEN)return;
    if(a.platz!==platz||!/^[a-f0-9]{16}$/.test(a.marke)||aktiv&&marke.toString('hex')!==a.marke)return raus();
    if(aktiv)return;
    clearTimeout(ende);
    marke=Buffer.from(a.marke,'hex');
    akt.get(platz)?.terminate();
    akt.set(platz,ws);aktiv=true;
    ws.send(Buffer.from([3,platz]));
    auffrischung=setInterval(()=>Date.now()-letztes>6000?raus():pruefen(),8000);
   }catch{raus()}finally{prueft=false;pruefungen--}
  }
  ws.on('message',(b,binary)=>{
   let t=Date.now();
   if(t-fenster>=1000){n=0;fenster=t}
   if(++n>(req.url==='/ping'?12:55))return raus();
   letztes=t;
   if(req.url==='/ping'){
    if(binary&&b.length===1&&b[0]===2)ws.send(b);else raus();
    return;
   }
   if(!aktiv){
    if(binary||prueft||b.length!==66||!/^([0-3]):[a-f0-9]{64}$/.test(b.toString()))return raus();
    platz=Number(b.toString()[0]);proof=b.toString().slice(2);
    pruefen();return;
   }
   if(akt.get(platz)!==ws||!binary)return raus();
   if(b.length===1&&b[0]===2){ws.send(b);return}
   // Zentimeternahe Auflösung auf der ganzen Karte. Der Server legt den Absender fest.
   if(b.length!==8||b[0]!==1||!b[1]||Math.abs(b.readInt16LE(2))>8192||
      Math.abs(b.readInt16LE(4))>12800||Math.abs(b.readInt16LE(6))>25900)return raus();
   const paket=Buffer.alloc(17);
   b.copy(paket);paket[8]=platz;marke.copy(paket,9);
   for(const peer of akt.values())if(peer!==ws&&peer.readyState===WebSocket.OPEN&&peer.bufferedAmount<1024)peer.send(paket);
  });
 });
 return {http,beenden(){for(const w of pool.clients)w.terminate();pool.close();http.close();http.closeAllConnections()}};
}
if(process.argv[1]&&pathToFileURL(process.argv[1]).href===import.meta.url){
 const test=process.argv.includes('--lokal');
 if(!test&&(!lobby||new URL(lobby).protocol!=='https:'))throw Error('LOBBY_URL must use HTTPS');
 const dienst=serverStart({test});
 dienst.http.listen(test?39173:Number(process.env.PORT||10000),test?'127.0.0.1':'0.0.0.0',
  ()=>console.log(test?'Lokale Bewegung bereit':'Seerunde bereit'));
 process.once('SIGTERM',()=>dienst.beenden());
 process.once('SIGINT',()=>dienst.beenden());
}
