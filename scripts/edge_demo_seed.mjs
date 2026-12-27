import {writeFileSync} from 'node:fs'

const days = [4,6,4,6,7,3,5,7,6,7,4,6,5,4,6,8,5,6,4,7,8,4,6,5,7,6,8,5,7,8]
const channels = ['Thẻ quốc tế','Chuyển khoản','Ví điện tử','QR Pay']
const rows = []
for (const currency of ['USD','EUR']) {
  for (let day=1; day<=30; day++) {
    const count=days[day-1]-(currency==='EUR'?1:0)
    for (let j=0; j<count; j++) {
      const seed=day*23+j*13+(currency==='EUR'?71:0)
      rows.push({id:'DF-'+(currency==='USD'?41000:61000)+String(day).padStart(2,'0')+j,
        day, currency, time:String(9+j).padStart(2,'0')+':'+String(seed%60).padStart(2,'0'),
        channel:channels[seed%4], amount:3500+seed*997%65000,
        pending:day===30&&j>=count-3?1:0})
    }
  }
  const tail=rows.filter(row=>row.currency===currency)
  rows.push({...tail.at(-4)})
  rows.push({...tail.at(-3),id:'DF-119'+(currency==='USD'?700:800),
    amount:-5200,time:'17:40'})
}
const quote = value => "'"+String(value).replaceAll("'","''")+"'"
const statements=['DELETE FROM demo_transactions;']
for (const [index,row] of rows.entries()) statements.push(`INSERT INTO demo_transactions
  (row_id,tx_id,day,currency,time,channel,amount_cents,pending) VALUES
  (${index+1},${quote(row.id)},${row.day},${quote(row.currency)},${quote(row.time)},
   ${quote(row.channel)},${row.amount},${row.pending});`)
const target=process.argv[2]
if (!target) throw Error('pass output SQL path')
writeFileSync(target,statements.join('\n')+'\n')
console.log(JSON.stringify({rows:rows.length,currencies:['USD','EUR'],output:target}))
