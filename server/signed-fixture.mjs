// Generate short, self-contained repository chains for loopback tests.
// The directory only receives public documents. Private keys stay in memory.
import assert from 'node:assert/strict'
import {ECDH,generateKeyPairSync,sign,createHash} from 'node:crypto'
import {cidForLex,decodeAll,encode} from '@atproto/lex-cbor'
import {CarBufferWriter} from '@ipld/car'
import {base58btc} from 'multiformats/bases/base58'

export const service=[{id:'#atproto_pds',type:'AtprotoPersonalDataServer',serviceEndpoint:'https://pds.example.org'}]
export const commitFields={rebase:false,tooBig:false,blobs:[]}

export const block=async value=>({cid:await cidForLex(value),bytes:encode(value)})

// Construct the whole forward tree from a map of records. Each pass
// collapses one level bottom-up, leaving taller keys as separators.
export async function tree(records) {
  const blocks=[]
  let layer=[...records.keys()].sort().map(k=>({
    key:Buffer.from(k),v:records.get(k),
    height:Math.clz32(createHash('sha256').update(k).digest().readUInt32BE())>>1
  }))
  for(let height=0;;height++) {
    const next=[]
    let e=[],l=null,last=Buffer.alloc(0)
    async function flush() {
      const b=await block({e,l})
      blocks.push(b)
      next.push({child:b.cid})
      e=[]
      l=null
      last=Buffer.alloc(0)
    }
    for(const it of layer) {
      if(it.child) {
        if(e.length) e.at(-1).t=it.child
        else l=it.child
      } else if(it.height===height) {
        let p=0
        while(p<last.length && last[p]===it.key[p]) p++
        e.push({p,k:it.key.subarray(p),v:it.v,t:null})
        last=it.key
      } else {
        assert(it.height>height)
        if(e.length || l) await flush()
        next.push(it)
      }
    }
    if(e.length || l || !layer.length) await flush()
    if(next.length===1 && next[0].child) return blocks
    layer=next
  }
}

// Assign distinct relay positions when inserting controls or interleaving
// independent synthetic streams. The signed CARs remain byte-for-byte intact.
export function ordered(...frames) {
  return frames.map((f,i)=>{
    const [header,body]=decodeAll(f)
    return Buffer.concat([encode(header),encode({...body,seq:i+1})])
  })
}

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

export async function synthetic(keys,{brokenPrev=false,offset=0,multi=false,padding=0,empty=false,deep=false}={}) {
  const frames=[], mutations=[]
  for (const [i,curve] of ['secp256k1','prime256v1'].entries()) {
    const did='did:plc:'+String.fromCharCode(97+offset+i).repeat(24)
    const {privateKey,multikey}=keyPair(curve)
    keys.set(did,{id:did,service,verificationMethod:[{id:'#atproto',controller:did,type:'Multikey',publicKeyMultibase:multikey}]})
    let since=null, prevData=null, prev=null
    const tree=[]
    if(empty && i===0) {
      const root={e:[],l:null}
      prevData=await cidForLex(root)
      since='3lzzzzzzzzzz2'
      const fields={did,rev:since,data:prevData,prev:null,version:3}
      const signed={...fields,sig:issue(encode(fields),privateKey)}
      prev=await cidForLex(signed)
      const w=CarBufferWriter.createWriter(new ArrayBuffer(1024),{roots:[prev]})
      w.write({cid:prev,bytes:encode(signed)})
      w.write({cid:prevData,bytes:encode(root)})
      frames.push(Buffer.concat([encode({op:1,t:'#commit'}),encode({...commitFields,repo:did,seq:1,
        rev:since,since:null,commit:prev,ops:[],blocks:w.close(),time:'2026-01-01T00:00:00Z'})]))
    }
    for (let j=0;j<(i?3:5);j++) {
      const action=j<3?'create':j===3?'update':'delete'
      const rev=`3lzzzzzzzzzz${'abcde'[j]}`
      const path=`app.bsky.feed.post/${j<3?j:0}`
      const record={$type:'app.bsky.feed.post',text:`version ${j}`}
      if(deep && !j) record.deep=Array.from({length:126}).reduce(v=>[v],Buffer.of(1))
      if(padding && i===1 && !j) record.text+='x'.repeat(padding)
      const cid=action==='delete'?null:await cidForLex(record)
      const previous=action==='create'?{}:{prev:tree[0].v}
      if (cid) tree[j<3?j:0]={k:Buffer.from(path),p:0,t:null,v:cid}
      else tree.shift()
      const node={e:tree,l:null}
      const ops=[{path,action,cid,...previous}]
      // One signed commit produces two deliveries. Keep both records in
      // subsequent roots even though only the new operation is transmitted.
      if (multi && i===1) {
        const extra='app.bsky.feed.post/extra'
        node.e=[...tree,{k:Buffer.from(extra),p:0,t:null,v:tree[0].v}]
        if (j===0) ops.push({path:extra,action,cid})
      }
      // These four paths all have height zero. Prefixes are relative to
      // the preceding full key in the same node, even after a deletion.
      node.e=node.e.map(({k,t,v},index,entries)=>{
        let p=0
        if(index) while(p<k.length && k[p]===entries[index-1].k[p]) p++
        return {k:k.subarray(p),p,t,v}
      })
      const data=await cidForLex(node)
      const fields={did,rev,data,prev:brokenPrev && i && j===1?prevData:prev,version:3}
      const signed={...fields,sig:issue(encode(fields),privateKey)}
      const commit=await cidForLex(signed)
      const writer=CarBufferWriter.createWriter(new ArrayBuffer(4096+record.text.length),{roots:[commit]})
      writer.write({cid:commit,bytes:encode(signed)})
      writer.write({cid:data,bytes:encode(node)})
      if (cid) writer.write({cid,bytes:encode(record)})
      const seq=2*j+i+1+Number(empty)
      const msg={...commitFields,seq,repo:did,rev,since,prevData,commit,blocks:writer.close(),ops,time:'2026-01-01T00:00:00Z'}
      const wire=Buffer.concat([encode({op:1,t:'#commit'}),encode(msg)])
      if (j<3) frames[seq-1]=wire
      else mutations.push(wire)
      since=rev
      prevData=data
      if (i || empty) prev=commit
    }
  }
  return {frames,mutations}
}
