'use strict'
const $ = id => document.getElementById(id)
const days = [4,6,4,6,7,3,5,7,6,7,4,6,5,4,6,8,5,6,4,7,8,4,6,5,7,6,8,5,7,8]
const state = JSON.parse(sessionStorage.getItem('df-ledger-1') || '{"period":14,"currency":"USD","runs":0,"added":[],"posted":[]}')
const apiSession = sessionStorage.getItem('df-api-session') || crypto.randomUUID()
sessionStorage.setItem('df-api-session', apiSession)
let apiMode=false, apiRows=null, apiError=''
const channels = ['Thẻ quốc tế','Chuyển khoản','Ví điện tử','QR Pay']
const labels = ['Đã khớp','Chờ đối soát','Trùng mã','Sai số tiền']
const pad = n => String(n).padStart(2,'0')
const date = n => pad(n)+'/11'
const fmt = n => (n/100).toLocaleString('vi-VN',{minimumFractionDigits:2, maximumFractionDigits:2})
const sum = rows => rows.reduce((t,r)=>t+r.amount,0)
const symbol = (d,size=17) => '<svg width="'+size+'" height="'+size+'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="'+d+'"/></svg>'
const refresh = symbol('M21 4v6h-6M3 20v-6h6M4 8a9 9 0 0 1 16 1M20 16a9 9 0 0 1-16-1')
const add = symbol('M12 4v16M4 12h16')
const money = () => state.currency==='USD'?'USD':'EUR'
const period = () => [7,14,30].includes(state.period)?state.period:14
let page=0, filter=-1, query='', selectedDay=0
function transactions(){
  if(apiMode && apiRows)return apiRows
  const c=money()
  const records=[]
  for(let day=31-period();day<=30;day++){
    const count=days[day-1]-(c==='EUR'?1:0)
    for(let j=0;j<count;j++){
      const seed=day*23+j*13+(c==='EUR'?71:0)
      records.push({day,id:'DF-'+(c==='USD'?41000:61000)+pad(day)+j,
        time:pad(9+j)+':'+pad(seed%60),channel:channels[seed%4],
        amount:3500+seed*997%65000,pending:day===30&&j>=count-3})
    }
  }
  records.push({...records.at(-4),copy:true})
  records.push({...records.at(-3),id:'DF-119'+(c==='USD'?700:800),amount:-5200,time:'17:40'})
  if(state.added.includes(c))records.push({id:'DF-89'+(c==='USD'?3001:3002),day:29,time:'19:50',channel:channels[1],amount:12345,late:true,pending:true})
  const ids=new Set()
  return records.map(r=>{
    const status=r.amount<=0?3:ids.has(r.id)?2:r.pending&&!state.posted.includes(r.id)?1:0
    if(status<2)ids.add(r.id)
    return {...r,status}
  }).reverse()
}
function chart(rows){
  const daily=Array.from({length:period()},(_,i)=>{
    const day=31-period()+i
    return {day,value:sum(rows.filter(r=>r.day===day))}
  })
  const peak=Math.max(1,Math.ceil(Math.max(...daily.map(d=>d.value))/100000)*1000)
  return `<div class="plot"><div class="axis">${[4,3,2,1,0].map(k=>'<span>'+((peak*k/4).toLocaleString('vi-VN'))+'</span>').join('')}</div>
  <div class="columns">${daily.map(({day,value},i)=>`<button data-day="${day}" aria-pressed="${day===selectedDay}" aria-label="${date(day)} · ${fmt(value)} ${money()}">
  <svg viewBox="0 0 22 100" preserveAspectRatio="none" aria-hidden="true"><rect x="0" y="${100-value/peak}" width="22" height="${value/peak}" rx="2"/></svg>
  <small>${i%Math.ceil(period()/14)===0?pad(day):''}</small><span>${date(day)} · ${fmt(value)}</span></button>`).join('')}</div></div>`
}
function badge(status){
  return `<span class="badge s${status}">${labels[status]}</span>`
}
function render(message=''){
  sessionStorage.setItem('df-ledger-1',JSON.stringify(state))
  const records=transactions()
  const done=records.filter(r=>!r.status), waiting=records.filter(r=>r.status===1)
  const total=sum(done)
  $('app').innerHTML=`<header><div class="wrap top"><div class="brand"><svg width="32" height="32" viewBox="0 0 32 32"><path fill="#6ce4bc" d="M1 9L16 1L31 9L16 17Z M1 15L5 13L16 19L27 13L31 15L16 23Z M1 21L5 19L16 25L27 19L31 21L16 29Z"/></svg>DataForge</div>
  <div class="dept">Vận hành tài chính</div><div class="push"></div><button id="export">${symbol('M12 3v12M7 10l5 5 5-5M4 16v5h16v-5')} Xuất CSV</button><span class="avatar">TC</span></div></header>
  <div class="wrap"><div class="title"><h1>Đối soát giao dịch</h1><div class="push"></div>
  <label class="picker">${symbol('M4 5h16v16H4ZM4 10h16M8 3v4M16 3v4')}<select id="period" aria-label="Kỳ báo cáo">${[7,14,30].map(v=>`<option value="${v}" ${period()===v?'selected':''}>${date(31-v)} – 30/11/2026</option>`).join('')}</select></label>
  <select id="currency" aria-label="Đơn vị tiền tệ"><option>USD</option><option>EUR</option></select></div>
  <section class="metrics">
  <div>Giá trị đã khớp<strong id="net">${fmt(total)} <small>${money()}</small></strong></div>
  <div>Đã đối soát<strong>${done.length} <small>/ ${records.length}</small></strong></div>
  <div>Chờ đối soát<strong id="pending">${waiting.length}</strong></div>
  <div>Ngoại lệ<strong class="error">${records.length-done.length-waiting.length}</strong></div></section>
  <div class="charts"><section><div class="line"><h2>Giá trị theo ngày</h2><small>Tháng 11 · ${money()}</small></div>${chart(done)}</section>
  <section><h2>Cơ cấu thanh toán</h2><div class="mix">${channels.map(channel=>({channel,value:sum(done.filter(r=>r.channel===channel))})).sort((a,b)=>b.value-a.value).map(({channel,value})=>`<div><div class="line">${channel}<b>${(total?value*100/total:0).toFixed(1).replace('.',',')}%</b></div><meter value="${value}" max="${Math.max(1,total)}"></meter></div>`).join('')}</div></section></div>
  <section class="ledger"><div class="tools"><h2>Danh sách giao dịch</h2><div class="push"></div>
  <button id="late" ${state.added.includes(money())?'disabled':''}>${add} Bổ sung giao dịch muộn</button>
  <button id="run">${refresh} ${waiting.length?'Đối soát ('+waiting.length+')':'Đối soát lại'}</button></div>
  <div class="tools filters"><input type="search" id="search" placeholder="Tìm mã giao dịch" aria-label="Tìm mã giao dịch"><select id="status" aria-label="Trạng thái"><option value="-1">Tất cả trạng thái</option>${labels.map((l,i)=>`<option value="${i}">${l}</option>`).join('')}</select>${selectedDay?'<button id="clear">'+date(selectedDay)+' ×</button>':''}<output id="result">${message}</output></div>
  <div class="row head"><span>Mã giao dịch</span><span>Thời gian</span><span>Kênh thanh toán</span><span>Số tiền (${money()})</span><span>Trạng thái</span></div>
  <div id="rows"></div><div class="line pages"><span id="range"></span><div><button id="prev" aria-label="Trang trước">‹</button> <button id="next" aria-label="Trang sau">›</button></div></div></section>
  <footer class="line"><span id="source">${apiMode?'API + D1 · dữ liệu mẫu':'Bản xem trước · dữ liệu mẫu'}</span><button id="reset">Khôi phục dữ liệu mẫu</button></footer></div><dialog id="detail"></dialog>`
  $('currency').value=money()
  $('status').value=filter
  $('search').value=query
  $('search').oninput=e=>{query=e.target.value;page=0;table()}
  $('status').onchange=e=>{filter=Number(e.target.value);page=0;table()}
  $('prev').onclick=()=>{page--;table()}
  $('next').onclick=()=>{page++;table()}
  $('period').onchange=async e=>{state.period=Number(e.target.value);clear();if(apiMode)await loadApi();render()}
  $('currency').onchange=async e=>{state.currency=e.target.value;clear();if(apiMode)await loadApi();render()}
  $('reset').onclick=async()=>{
    if(apiMode && !await apiAction('reset'))return
    Object.assign(state,{period:14,currency:'USD',runs:0,posted:[],added:[]})
    clear();if(apiMode)await loadApi();render();scrollTo(0,0)
  }
  $('late').onclick=async()=>{
    if(apiMode && !await apiAction('add_late'))return
    if(!state.added.includes(money()))state.added.push(money())
    clear();filter=1;if(apiMode)await loadApi();render('Đã nhận giao dịch ngày 29/11')
  }
  $('run').onclick=async()=>{
    if(apiMode){
      const result=await apiAction('reconcile')
      if(!result)return
      state.runs++;clear();await loadApi()
      render('Kỳ '+state.runs+' · '+result.changed+' giao dịch mới · '+fmt(result.amount_cents)+' '+money())
      return
    }
    state.posted.push(...waiting.map(r=>r.id))
    state.runs++
    clear()
    render('Kỳ '+state.runs+' · '+waiting.length+' giao dịch mới · '+fmt(sum(waiting))+' '+money())
  }
  document.querySelectorAll('[data-day]').forEach(b=>b.onclick=()=>{
    const day=+b.dataset.day
    clear();selectedDay=day;render();$('search').scrollIntoView({block:'center'})
  })
  if($('clear'))$('clear').onclick=()=>{selectedDay=0;page=0;table();$('clear').remove()}
  $('export').onclick=()=>{
    const body=filtered().map(r=>[r.id,date(r.day)+'/2026',r.time,r.channel,(r.amount/100).toFixed(2),money(),labels[r.status]].join(','))
    const url=URL.createObjectURL(new Blob(['\ufeffMã,Ngày,Giờ,Kênh,Số tiền,Đơn vị,Trạng thái\n'+body.join('\n')],{type:'text/csv'}))
    const a=document.createElement('a');a.href=url;a.download='DataForge-'+money()+'-202611.csv';a.click()
    setTimeout(()=>URL.revokeObjectURL(url),1500)
  }
  table()
}
function clear(){query='';selectedDay=0;filter=-1;page=0}
function filtered(){
  return transactions().filter(r=>(filter===-1||filter===r.status)&&(!selectedDay||selectedDay===r.day)&&r.id.includes(query.trim().toUpperCase()))
}
function table(){
  const rows=filtered(), start=page*8
  $('prev').disabled=!page
  $('next').disabled=start+8>=rows.length
  $('range').textContent=rows.length?(start+1)+' – '+Math.min(rows.length,start+8)+' trên '+rows.length+' giao dịch':'0 giao dịch'
  $('rows').innerHTML=rows.slice(start,start+8).map(r=>`<button class="row"><b>${r.id}</b><span>${date(r.day)} · ${r.time}</span><span>${r.channel}</span><b>${fmt(r.amount)}</b><span>${badge(r.status)}</span></button>`).join('')||'<p>Không tìm thấy giao dịch</p>'
  document.querySelectorAll('#rows button').forEach((b,i)=>b.onclick=()=>{
    const r=rows[start+i]
    $('detail').innerHTML=`<div class="line"><h2>Chi tiết giao dịch</h2><button id="close" aria-label="Đóng">×</button></div><strong>${fmt(r.amount)} ${money()}</strong>${badge(r.status)}
    <p>${['Đã ghi nhận vào doanh thu.','Chờ kiểm tra và ghi nhận.','Mã đã được ghi nhận. Không cộng thêm vào doanh thu.','Giá trị thanh toán âm. Cần kiểm tra chứng từ.'][r.status]}</p>
    <div class="line">Mã giao dịch<b>${r.id}</b></div><div class="line">Thời gian<b>${date(r.day)}/2026 · ${r.time}</b></div><div class="line">Kênh<b>${r.channel}</b></div>${r.late?'<p>Nhận bổ sung ngày 30/11/2026</p>':''}`
    $('close').onclick=()=>$('detail').close()
    $('detail').showModal()
  })
}
async function loadApi(){
  try{
    const params=new URLSearchParams({session:apiSession,currency:money(),period:String(period())})
    const response=await fetch('/api/ledger?'+params,{cache:'no-store'})
    if(response.status===404){apiMode=false;apiRows=null;apiError='';return}
    if(!response.ok)throw Error('API '+response.status)
    const data=await response.json()
    if(!Array.isArray(data.records))throw Error('API response')
    apiMode=true;apiRows=data.records;apiError=''
    state.added=state.added.filter(currency=>currency!==money())
    if(data.late_added)state.added.push(money())
  }catch(error){apiError='Không tải được API đối soát: '+error.message;apiRows=[];apiMode=true}
}
async function apiAction(action){
  try{
    const response=await fetch('/api/ledger',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({session:apiSession,currency:money(),period:period(),action})})
    if(!response.ok)throw Error('API '+response.status)
    return await response.json()
  }catch(error){render('Không thực hiện được: '+error.message);return null}
}
render()
loadApi().then(()=>render(apiError))
