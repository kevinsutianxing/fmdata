"""Local fmdata query form. No remote scripts or external calls."""

PAGE = """<!doctype html><html lang="zh"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>fmdata ｜ 一致预期</title>
<style>
body{font:16px/1.65 system-ui,sans-serif;color:#163045;background:#f4f7fa;margin:5vh auto;max-width:900px;padding:0 4vw}
h1{font-size:25px}small,label{color:#345e76}form{display:flex;gap:8px}input,button{border:1px solid #abc1cc;border-radius:8px;padding:12px;font:inherit}
input{min-width:0;flex:1}button{background:#006b70;color:white;cursor:pointer}button:disabled{opacity:.6}
pre,details{font:inherit;background:white;padding:16px;border-radius:10px;white-space:pre-wrap;overflow-wrap:anywhere}
table{font-variant-numeric:tabular-nums;text-align:right;width:100%;font-size:14px}summary{cursor:pointer}td,th{padding:5px;border-bottom:1px solid #edf1f2}
</style><main><small>fmdata　/　A 股研究</small><h1>一致预期查询</h1>
<form><input maxlength="512" required aria-label="问题" placeholder="查宁德时代和比亚迪近30天滚动一致预期">
<button>查询</button></form>
<p><label><input type="checkbox" id="pit"> 回测模式，排除当月未冻结数据</label></p>
<small>可输入股票简称、代码或多只股票。试试「昨天中际旭创的盈利预测」或「茅台近90天EPS修正」。</small>
<section aria-live="polite"></section></main>
<script>
const form=document.querySelector('form'), out=document.querySelector('section');
function add(parent,tag,text){let e=document.createElement(tag);e.textContent=text;parent.append(e);return e}
form.onsubmit=async e=>{
 e.preventDefault(); const p=new URLSearchParams({q:form.querySelector('input').value});
 if(document.querySelector('#pit').checked)p.set('mode','pit');
 const b=form.querySelector('button'); b.disabled=true;out.textContent='查询中…';
 try{
 const r=await fetch('/ask?'+p),d=await r.json();
 if(!r.ok)throw Error(d.detail||'查询未完成');
 out.textContent='';add(out,'small','截至 '+d.as_of+'　'+d.scope);
 add(out,'pre',d.answer);
 for(const x of d.results){
 if(!x.series?.length)continue;
 let box=add(out,'details','');add(box,'summary',(x.name||x.code)+' 逐日滚动预期 · '+x.series.length+' 条');
 let t=add(box,'table',''),h=add(t,'tr','');
 for(const k of ['日期','EPS（元）','净利润（亿）','营收（亿）','更新时间'])add(h,'th',k);
 for(const v of [...x.series].reverse()){
 let row=add(t,'tr','');
 for(const val of [v.as_of,v.eps,...[v.net_profit_cny,v.revenue_cny].map(n=>n==null?'—':(n/1e8).toFixed(2)),v.source_updated_at])add(row,'td',val??'—');
 }}
 }catch(err){out.textContent=err.message}finally{b.disabled=false}
};
</script></html>"""
