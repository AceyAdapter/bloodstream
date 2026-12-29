// Generate short, self-contained repository chains for loopback tests.
// The directory only receives public documents. Private keys stay in memory.
import {ECDH,generateKeyPairSync,sign} from 'node:crypto'
import {cidForLex,encode} from '@atproto/lex-cbor'
import {CarBufferWriter} from '@ipld/car'
import {base58btc} from 'multiformats/bases/base58'

export function keyPair(curve) {
  const {publicKey,privateKey}=generateKeyPairSync('ec',{namedCurve:curve})
  const {x,y}=publicKey.export({format:'jwk'})
  const point=ECDH.convertKey(Buffer.concat([Buffer.of(4),Buffer.from(x,'base64url'),Buffer.from(y,'base64url')]),
    curve,undefined,undefined,'compressed')
  const prefix=curve==='secp256k1'?Buffer.of(0xe7,1):Buffer.of(0x80,0x24)
  return {publicKey,privateKey,prefix,multikey:base58btc.encode(Buffer.concat([prefix,point]))}
}

export function issue(bytes,privateKey,high=false) {
  for (;;) {
    const sig=sign('sha256',bytes,{key:privateKey,dsaEncoding:'ieee-p1363'})
    if (high ? sig[32]>=0x80 : sig[32]<0x7f) return sig
  }
}

export async function synthetic(keys,{brokenPrev=false,offset=0,multi=false}={}) {
  const frames=[], mutations=[]
  for (const [i,curve] of ['secp256k1','prime256v1'].entries()) {
    const did='did:plc:'+String.fromCharCode(97+offset+i).repeat(24)
    const {privateKey,multikey}=keyPair(curve)
    keys.set(did,{id:did,verificationMethod:[{id:'#atproto',controller:did,type:'Multikey',publicKeyMultibase:multikey}]})
    let since=null, prevData=null, prev=null
    const tree=[]
    for (let j=0;j<(i?3:5);j++) {
      const action=j<3?'create':j===3?'update':'delete'
      const rev=`3lzzzzzzzzzz${'abcde'[j]}`
      const path=`app.bsky.feed.post/${j<3?j:0}`
      const record={$type:'app.bsky.feed.post',text:`version ${j}`}
      const cid=action==='delete'?null:await cidForLex(record)
      if (cid) tree[j<3?j:0]={k:Buffer.from(path),p:0,t:null,v:cid}
      else tree.shift()
      const node={e:tree,l:null}
      const ops=[{path,action,cid}]
      // One signed commit produces two deliveries. Keep both records in
      // subsequent roots even though only the new operation is transmitted.
      if (multi && i===1) {
        const extra='app.bsky.feed.post/extra'
        node.e=[...tree,{k:Buffer.from(extra),p:0,t:null,v:tree[0].v}]
        if (j===0) ops.push({path:extra,action,cid})
      }
      const data=await cidForLex(node)
      const fields={did,rev,data,prev:brokenPrev && i && j===1?prevData:prev,version:3}
      const signed={...fields,sig:issue(encode(fields),privateKey)}
      const commit=await cidForLex(signed)
      const writer=CarBufferWriter.createWriter(new ArrayBuffer(4096),{roots:[commit]})
      writer.write({cid:commit,bytes:encode(signed)})
      writer.write({cid:data,bytes:encode(node)})
      if (cid) writer.write({cid,bytes:encode(record)})
      const seq=2*j+i+1
      const msg={seq,repo:did,rev,since,prevData,commit,blocks:writer.close(),ops,time:'2026-01-01T00:00:00Z'}
      const wire=Buffer.concat([encode({op:1,t:'#commit'}),encode(msg)])
      if (j<3) frames[seq-1]=wire
      else mutations.push(wire)
      since=rev
      prevData=data
      if (i) prev=commit
    }
  }
  return {frames,mutations}
}
