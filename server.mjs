// Seerunde · ein Prozess für genau eine Viererlobby.
// Echtzeit-Zustände werden weitergereicht und nicht gespeichert.
import {createServer} from 'node:http';
import {pathToFileURL} from 'node:url';
import {WebSocketServer, WebSocket} from 'ws';

// Nur flüchtige Zustände der vier anwesenden Spieler. Keine Namen, Anmeldedaten,
// Transaktionen oder Spielstände. Der Server bestimmt Platz und Absenderkennung.
const actions=new Set(['both','idle_both','beer_cig','bottle_smoke','phone','sick','carry','bottle','cig','beer','smoke','wave','']);
function rundenbild(b,platz,marke,jetzt){
 if(b.length<5||b.length>2048||!b.readUInt16LE(1))return;
 let p;
 try{p=JSON.parse(b.toString('utf8',3))}catch{return}
 if(!p||typeof p!=='object'||Array.isArray(p)||typeof p.sit!=='boolean'||!actions.has(p.act)||
    typeof p.say!=='string'||p.say.length>80||!Array.isArray(p.look)||p.look.length!==5||
    !Array.isArray(p.calls)||p.calls.length!==4||!p.fx||typeof p.fx!=='object')return;
 const n=(v,a=0,z=100000)=>Number.isFinite(v)?Math.min(z,Math.max(a,v)):0;
 const i=(v,max=4294967295)=>Math.floor(n(v,0,max));
 const m=v=>i(v,jetzt+6000),f=p.fx;
 const fx={bits:i(f.bits,65535),pose:i(f.pose,9),tanz:m(f.tanz),patient:i(f.patient,4),fall:i(f.fall),
  bau:m(f.bau),mann:i(f.mann,65535),musik:m(f.musik),lied:i(f.lied,4),bereit:f.bereit===true,
  spiel:m(f.spiel),punkte:i(f.punkte,200),ende:i(f.ende,3),bild:m(f.bild)};
 const bild={x:n(p.x,-22,22),z:n(p.z,-14,23),yaw:n(p.yaw,-10,10),sit:p.sit,lobby:false,
  bewegung:i(p.bewegung,255),act:p.act,say:p.say,stock:i(p.stock,20),hp:n(p.hp,0,100),
  incident:i(p.incident),eta:n(p.eta,0,5),back:n(p.back,0,1.35),sick:n(p.sick,0,2.2),
  calls:p.calls.map((v,j)=>j===platz?0:i(v)),look:p.look.map(v=>i(v,5)),fx};
 const paket=Buffer.concat([Buffer.from([4,platz]),marke,Buffer.from(JSON.stringify(bild))]);
 if(paket.length<=2048)return paket;
}

const lobby=process.env.LOBBY_URL;
export function serverStart({test=false}={}){
 const akt=new Map();
 const pool=new WebSocketServer({noServer:true,clientTracking:true,maxPayload:2048,perMessageDeflate:false});
 const http=createServer((req,res)=>{
  res.setHeader('Cache-Control','no-store');
  if(req.method!=='GET'||!['/','/healthz'].includes(req.url)){res.writeHead(404);res.end();return}
  res.setHeader('Content-Type','application/json');res.end(JSON.stringify({service:'Seerunde',protocol:1,lobby:1,version:'0.921'}));
 });
 http.on('upgrade',(req,socket,head)=>{
  if(!['/bewegung','/runde','/ping'].includes(req.url)||pool.clients.size>=20||req.headers.origin){socket.destroy();return}
  socket.setNoDelay(true);
  pool.handleUpgrade(req,socket,head,ws=>pool.emit('connection',ws,req));
 });
 let pruefungen=0;
 pool.on('connection',(ws,req)=>{
  ws.on('error',()=>ws.terminate());
  ws.runde=req.url==='/runde';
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
   if(++n>(req.url==='/ping'?12:ws.runde?65:55))return raus();
   letztes=t;
   if(req.url==='/ping'){
    // Isolierte Laufzeitprobe mit demselben Parser, ohne Kontakt zur Lobby.
    if(binary&&b.length===1&&b[0]===2)ws.send(b);
    else if(binary&&b[0]===4&&rundenbild(b,0,Buffer.alloc(8),t))ws.send(Buffer.from([5,b[1],b[2]]));
    else raus();
    return;
   }
   if(!aktiv){
    if(binary||prueft||b.length!==66||!/^([0-3]):[a-f0-9]{64}$/.test(b.toString()))return raus();
    platz=Number(b.toString()[0]);proof=b.toString().slice(2);
    pruefen();return;
   }
   if(akt.get(platz)!==ws||!binary)return raus();
   if(b.length===1&&b[0]===2){ws.send(b);return}
   if(ws.runde&&b[0]===4){
    const paket=rundenbild(b,platz,marke,t);
    if(!paket||ws.bufferedAmount>16384)return raus();
    for(const peer of akt.values()){
     if(peer!==ws&&peer.runde&&peer.readyState===WebSocket.OPEN&&peer.bufferedAmount<8192)peer.send(paket);
    }
    // Quittung erst nach Prüfung und Weitergabe. Kein Echo der Clientdaten.
    ws.send(Buffer.from([5,b[1],b[2]]));return;
   }
   // Zentimeternahe Auflösung auf der ganzen Karte. Der Server legt den Absender fest.
   if(b.length!==8||b[0]!==1||!b[1]||Math.abs(b.readInt16LE(2))>8192||
      Math.abs(b.readInt16LE(4))>12800||Math.abs(b.readInt16LE(6))>25900)return raus();
   const paket=Buffer.alloc(17);
   b.copy(paket);paket[8]=platz;marke.copy(paket,9);
   for(const peer of akt.values())if(peer!==ws&&peer.readyState===WebSocket.OPEN&&peer.bufferedAmount<(peer.runde?8192:1024))peer.send(paket);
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
