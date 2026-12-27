const $ = selector => document.querySelector(selector);
const $$ = selector => document.querySelectorAll(selector);
const language = $('.language');
const menu = $('.menu');
const url = new URL(location.href);
const englishTitle = document.title;
const description = $('meta[name="description"]');
const englishDescription = description.content;

for (const item of $$('[data-zh]')) item.dataset.en = item.textContent;
for (const item of $$('[data-zh-label]')) item.dataset.enLabel = item.getAttribute('aria-label');

function setLanguage(lang) {
  const zh = lang === 'zh-CN';
  document.documentElement.lang = lang;
  document.title = zh ? 'FlakeMint — Rust 无锁分布式 ID 生成器' : englishTitle;
  description.content = zh
    ? '用 Nivo 和 Snowflake 在 Rust 中生成 64 位分布式 ID。在线解析 ID、对比性能，运行第一个示例。'
    : englishDescription;
  for (const item of $$('[data-zh]')) item.textContent = zh ? item.dataset.zh : item.dataset.en;
  for (const item of $$('[data-zh-label]')) {
    item.setAttribute('aria-label', zh ? item.dataset.zhLabel : item.dataset.enLabel);
  }
  for (const button of $$('.options button')) button.setAttribute('aria-pressed', button.lang === lang);
  $('#guide').href = 'https://github.com/houseme/flakemint/blob/main/' + (zh ? 'README_CN.md' : 'README.md');
  language.open = false;
}

if (url.searchParams.get('lang') === 'zh-CN') setLanguage('zh-CN');
for (const button of $$('.options button')) {
  button.addEventListener('click', () => {
    setLanguage(button.lang);
    $('.language summary').focus();
    const current = new URL(location.href);
    if (button.lang === 'en') current.searchParams.delete('lang');
    else current.searchParams.set('lang', button.lang);
    // Some browsers restrict history updates on local files.
    try { history.replaceState(null, '', current); } catch { /* The page is already translated. */ }
  });
}

function toggleMenu(open) {
  menu.setAttribute('aria-expanded', open);
  $('#nav').classList.toggle('open', open);
}
menu.addEventListener('click', event => {
  const open = menu.getAttribute('aria-expanded') !== 'true';
  toggleMenu(open);
  if (open && event.detail === 0) $('#nav a').focus();
});
document.addEventListener('click', event => {
  if (!language.contains(event.target)) language.open = false;
  if (!menu.contains(event.target)) toggleMenu(false);
});
document.addEventListener('keydown', event => {
  if (event.key !== 'Escape') return;
  if (language.open) {
    language.open = false;
    $('.language summary').focus();
  } else if ($('#nav').classList.contains('open')) {
    toggleMenu(false);
    menu.focus();
  }
});

const sections = [...$$('nav a[href^="#"]')];
let previous = $('#nav [aria-current]');
function trackSection() {
  const active = $('#start').getBoundingClientRect().top <= 130
    ? null
    : sections.findLast(link => $(link.hash).getBoundingClientRect().top <= 130);
  if (active === previous) return;
  previous?.removeAttribute('aria-current');
  active?.setAttribute('aria-current', 'location');
  previous = active;
}
window.addEventListener('scroll', trackSection, { passive: true });
trackSection();

let toastTimer;
function notify(en, zh) {
  clearTimeout(toastTimer);
  $('.toast').textContent = document.documentElement.lang === 'en' ? en : zh;
  toastTimer = setTimeout(() => { $('.toast').textContent = ''; }, 2000);
}

for (const button of $$('[data-copy]')) {
  button.addEventListener('click', async () => {
    const source = document.getElementById(button.dataset.copy);
    try {
      await navigator.clipboard.writeText(source.textContent);
      notify('Copied to clipboard', '已复制到剪贴板');
    } catch {
      const range = document.createRange();
      range.selectNodeContents(source);
      const selection = window.getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      notify('Text selected. Use your device’s Copy command.', '文本已选中，请使用设备的复制功能。');
    }
  });
}

for (const control of $$('[data-engine]')) {
  control.addEventListener('click', () => {
    const engine = control.dataset.engine;
    for (const tab of $$('.editor [data-engine]')) {
      const selected = tab.dataset.engine === engine;
      tab.setAttribute('aria-pressed', selected);
      document.getElementById(tab.dataset.engine).hidden = !selected;
    }
    $('.editor .copy').dataset.copy = engine;
  });
}

// Each workload has its own time scale.
for (const row of $$('tbody tr')) {
  const cells = [...row.querySelectorAll('td')];
  const times = cells.map(cell => parseFloat(cell.textContent));
  cells.forEach((cell, i) => cell.style.setProperty('--length', 85 * times[i] / Math.max(...times) + '%'));
}

// Mirror FlakeMint's default wire layout. Keep the full ID out of Number.
const epoch = Date.UTC(2022, 0, 1);
const maxId = (1n << 63n) - 1n;
const bits = $('.bits');
for (const [field, width] of [['sign', 1], ['time', 41], ['center', 5], ['machine', 5], ['sequence', 12]]) {
  for (let i = 0; i < width; i++) {
    const cell = document.createElement('span');
    cell.className = field;
    bits.append(cell);
  }
}

function displayId(id) {
  const binary = id.toString(2).padStart(64, '0');
  for (let i = 0; i < 64; i++) {
    bits.children[i].textContent = binary[i];
    bits.children[i].classList.toggle('one', binary[i] === '1');
  }
  $('#current-id').value = id.toString();
  const iso = new Date(epoch + Number(id >> 22n)).toISOString();
  $('#timestamp').dateTime = iso;
  $('#timestamp').textContent = iso.slice(0, -1).replace('T', ' ') + ' UTC';
  $('#data-center').textContent = (id >> 17n) & 31n;
  $('#machine').textContent = (id >> 12n) & 31n;
  $('#sequence').textContent = id & 4095n;
}

// Browser-only samples, using the same node (3, 7) as the Rust examples.
let lastSample = -1n;
function generate() {
  const elapsed = Date.now() - epoch;
  if (elapsed < 0 || elapsed >= 2 ** 41) {
    notify('Clock outside the default timestamp range.', '当前时钟超出默认时间戳范围。');
    return;
  }
  let sample = (BigInt(elapsed) << 22n) | (103n << 12n);
  if (sample <= lastSample) {
    if ((sample >> 22n) < (lastSample >> 22n) || (lastSample & 4095n) === 4095n) {
      notify('Wait for the clock to advance.', '请等待时钟推进后重试。');
      return;
    }
    sample = lastSample + 1n;
  }
  lastSample = sample;
  displayId(sample);
}
$('#generate').addEventListener('click', generate);
generate();

const dialog = $('dialog');
const raw = $('#raw');
$('#decode').addEventListener('click', () => {
  raw.value = $('#current-id').value;
  $('#error').hidden = true;
  raw.removeAttribute('aria-invalid');
  dialog.showModal();
  raw.select();
});
$('#cancel').addEventListener('click', () => dialog.close());
$('#decode-form').addEventListener('submit', event => {
  event.preventDefault();
  const value = raw.value.trim();
  if (!/^\d{1,19}$/.test(value) || BigInt(value) > maxId) {
    $('#error').hidden = false;
    raw.setAttribute('aria-invalid', 'true');
    raw.focus();
    return;
  }
  displayId(BigInt(value));
  dialog.close();
});
