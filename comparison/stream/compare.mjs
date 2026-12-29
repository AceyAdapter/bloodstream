// Standalone conversion only. Abort on missing rows or unaccounted fields.
import {spawnSync} from 'node:child_process'
import {readFileSync} from 'node:fs'
import {createHash} from 'node:crypto'
import assert from 'node:assert/strict'
import {isDeepStrictEqual} from 'node:util'
const [, , file, zig, cpu='8'] = process.argv
const input = readFileSync(file)
function run(cmd, stdin) {
  const p = spawnSync('taskset',['-c',cpu,...cmd],{input:stdin,maxBuffer:256<<20})
  if(p.error) throw p.error
  assert.equal(p.status,0,p.stderr.toString())
  return p
}
const blood = (...args) => run(['target/bloodstream', ...args],input).stdout
const mode = (key,...args) => run([zig,file,key,...args])
const lines = b => b.toString().trimEnd().split('\n').map(JSON.parse)
const v2 = lines(blood('events'))
const v1 = lines(blood('events','--legacy'))
const stock = lines(mode('both','emit').stdout)
const direct = lines(mode('v2','emit').stdout)
assert.equal(v1.length,v2.length,'choose a capture without sync for the paired-wire test')
assert.equal(v2.length,direct.length)
assert.equal(stock.length,2*v2.length)
let omitted = 0
for(let i=0;i<v2.length;i++) {
  const a = v2[i], b = v1[i]
  assert.equal(a.payload.witnessedAt,a.payload.time)
  delete a.payload.witnessedAt
  if(b.kind!=='commit' && !('cursor' in stock[i*2])) {
    delete b.cursor
    omitted++
  }
  if(!isDeepStrictEqual(a,direct[i]) || !isDeepStrictEqual(a,stock[i*2+1]) || !isDeepStrictEqual(b,stock[i*2]))
    throw Error(`mismatch at row ${i+1}`)
}
const samples={bloodstream:[], stream_v2:[], stream_both:[]}
for(let i=0;i<4;i++) {
  const keys=Object.keys(samples)
  for(const k of i%2 ? keys.reverse() : keys) {
    const times = k==='bloodstream' ? lines(blood('measure')).map(r=>[r.events,r.ns]) :
      mode(k==='stream_v2'?'v2':'both').stderr.toString().trim().split('\n').map(s=>{
        const [n,,ns]=s.split(' ').map(Number)
        return [n,ns]
      })
    assert.equal(times.length,9)
    for(const [n] of times) assert.equal(n,v2.length)
    samples[k].push(...times.slice(2).map(t=>t[1]))
  }
}
const results = {input_sha256:createHash('sha256').update(input).digest('hex'), cpu:Number(cpu),
  events:v2.length, omitted_witnessedAt:v2.length,omitted_control_cursor:omitted}
for(const [k,samples_ns] of Object.entries(samples)) {
  const sorted=samples_ns.toSorted((a,b)=>a-b)
  const median_ns=(sorted[13]+sorted[14])/2
  results[k]={median_ns,events_s:Math.round(v2.length*1e9/median_ns),samples_ns}
}
console.log(JSON.stringify(results,null,2))
