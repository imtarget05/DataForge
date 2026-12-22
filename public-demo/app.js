const $ = id=>document.getElementById(id)
$('app').innerHTML = `<div class="grid"><section><h2>01 · Sự kiện đầu vào</h2>
<table><thead><tr><th>Mã</th><th>Tiền</th><th>Giá trị</th><th>Kết quả</th></tr></thead><tbody id="rows"></tbody></table>
<div class="actions"><button id="run">Chạy pipeline</button><button id="late" class="light">Thêm giao dịch đến muộn</button></div>
<p class="muted">Thử phát lại để kiểm tra tổng tiền. Sự kiện đến muộn thuộc ngày hôm trước.</p><output id="result"></output></section>
<section><h2>02 · Doanh thu Gold</h2><div id="gold"></div><p id="counts"></p></section></div>
<details><summary>Kiểm tra chất lượng và đối soát</summary><p>Giá trị lưu bằng cent. Pipeline loại số tiền âm, chỉ ghi nhận mỗi mã hợp lệ một lần và nhóm theo ngày giao dịch, loại tiền. Bản thử chạy bằng JavaScript. Hệ thống local dùng Kafka, Mage và PostgreSQL.</p></details>`
const source = [['A1','USD',12350],['A2','EUR',8000],['A1','USD',12350],['A3','USD',-500],['A4','USD',2500],['A5','EUR',1200]]
let state = JSON.parse(sessionStorage.df || '{}')
function render(run=false) {
  const seen = new Set(state.ids || [])
  let added=0, bad=0, dup=0
  $('rows').replaceChildren()
  source.slice(0,state.late?6:5).forEach(([id,c,n],i)=>{
    let status='Chờ'
    if (run) {
      if(n<0){bad++;status='Cách ly'}
      else if(seen.has(id)){dup++;status='Trùng'}
      else {seen.add(id);added++;status='Đã ghi'}
    } else status=state.status?.[i] || status
    if(run) (state.status ??= [])[i]=status
    const row=$('rows').insertRow()
    for(const v of [id,c,(n/100).toFixed(2),status]) row.insertCell().textContent=v
  })
  if(run) state.report = added+' mới · '+dup+' trùng · '+bad+' cách ly'
  state.ids=[...seen]
  sessionStorage.df=JSON.stringify(state)
  $('result').textContent=state.report || 'Chưa xử lý'
  $('late').disabled=!!state.late
  $('run').textContent=state.report?'Phát lại pipeline':'Chạy pipeline'
  $('counts').textContent=seen.size+' giao dịch hợp lệ duy nhất'
  $('gold').replaceChildren()
  for(const code of ['USD','EUR']) {
    const values=new Map(source.filter(([id,c])=>c===code && seen.has(id)).map(([id,,n])=>[id,n]))
    const total=[...values.values()].reduce((a,b)=>a+b,0)
    const row=document.createElement('div')
    row.className='line'
    row.append(code, Object.assign(document.createElement('strong'),{textContent:(total/100).toFixed(2)}))
    $('gold').append(row,'Hôm qua '+((values.get('A5')||0)/100).toFixed(2)+' · Hôm nay '+((total-(values.get('A5')||0))/100).toFixed(2))
  }
}
$('run').onclick=()=>render(true)
$('late').onclick=()=>{state.late=true;render();$('result').textContent='A5 đang chờ xử lý. Chạy lại pipeline.'}
$('reset').onclick=()=>{state={};render()}
render()
