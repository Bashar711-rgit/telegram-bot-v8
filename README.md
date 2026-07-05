# Telegram Bot v8.0 - RENDER EDITION

## نظام متقدم لمراقبة مجموعات تيليجرام واصطياد طلبات المساعدة الطلابية

---

## المميزات الرئيسية

- **6 حسابات تيليجرام** متصلة بشكل متوازي مع أولوية تلقائية
- **محرك فلترة ذكي** باستخدام Trie + Bloom Filter + Fuzzy Matching + Prefilter
- **قاعدة بيانات مزدوجة** تدعم SQLite و PostgreSQL (مع DATABASE_URL)
- **Health Check HTTP Server** متوافق مع Render و Prometheus
- **Producer-Consumer Pattern** للمعالجة المتوازية
- **Circuit Breaker** لكل حساب لمنع الفشل المتتالي
- **Dead Letter Queue** لإعادة محاولة الأحداث الفاشلة
- **Adaptive Rate Limiter** بنظام Token Bucket
- **Memory Monitor** مع كشف تسريب الذاكرة
- **Entity LRUCache** لتحسين الأداء
- **Session Rotation** لتحديث الجلسات تلقائياً
- **Auto-reconnection** مع backoff تصاعدي
- **uvloop** لتحسين أداء الحلقة التكرارية على Linux

---

## هيكل المشروع

```
telegram-bot-v8/
├── .gitignore              # ملفات مستثناة من Git
├── render.yaml             # تعريف خدمة Render
├── runtime.txt             # إصدار Python (3.11)
├── requirements.txt        # المكتبات المطلوبة
├── start.sh                # سكريبت بدء التشغيل
├── main.py                 # الملف الرئيسي (البوت)
├── config.py               # مدير الإعدادات
├── database.py             # طبقة قاعدة البيانات
├── filter_engine.py        # محرك الفلترة الذكي
├── monitors.py             # مراقبي الحسابات
├── keywords.json           # قاعدة بيانات الكلمات المفتاحية
└── accounts.env            # ملف بيانات الحسابات (لا ترفعه!)
```

---

## متطلبات التشغيل

- Python 3.11+
- pip
- (اختياري) PostgreSQL - لتشغيل الإنتاج على Render

---

## التثبيت والتشغيل المحلي

### 1. استنساخ المستودع

```bash
git clone <repo-url>
cd telegram-bot-v8
```

### 2. إنشاء بيئة افتراضية

```bash
python3 -m venv .venv
source .venv/bin/activate  # Linux/Mac
# أو: .venv\Scripts\activate  # Windows
```

### 3. تثبيت المكتبات

```bash
pip install -r requirements.txt
```

### 4. إعداد ملف الحسابات

أنشئ ملف `accounts.env`:

```env
# === CORE ===
TARGET_GROUP_ID=-1002707889921
ADMIN_CHAT_ID=8131176720
LOG_LEVEL=INFO
DB_TYPE=sqlite

# === MAIN ACCOUNT ===
MAIN_API_ID=29508560
MAIN_API_HASH=35d503fdaced793b421d35aa32a6edbf
MAIN_PHONE=+966578568011
MAIN_SESSION_NAME=main_account

# === ACCOUNT 1 ===
ACCOUNT_1_API_ID=37401332
ACCOUNT_1_API_HASH=1ffd5db938e0de4e333a2c77e7c1f33c
ACCOUNT_1_PHONE=+967770098642
ACCOUNT_1_SESSION_NAME=account1

# ... المزيد من الحسابات حسب الحاجة
```

### 5. التشغيل

```bash
python main.py
```

أو:

```bash
./start.sh local
```

---

## النشر على Render

### 1. رفع المشروع على GitHub

```bash
git init
git add .
git commit -m "Initial commit v8.0"
git remote add origin https://github.com/YOUR_USERNAME/telegram-bot-v8.git
git push -u origin main
```

### 2. إنشاء حساب على Render

- انتقل إلى [render.com](https://render.com) وسجل بحساب GitHub

### 3. إنشاء Background Worker

1. من لوحة التحكم: **New +** → **Background Worker**
2. اختر **Build and deploy from a Git repository**
3. اختر المستودع
4. Render سيتعرف تلقائياً على `render.yaml`
5. اضغط **Create Background Worker**

### 4. إضافة قاعدة بيانات PostgreSQL

1. من لوحة التحكم: **New +** → **PostgreSQL**
2. سمها `bot-db`
3. بعد الإنشاء، انسخ **Internal Database URL**
4. اذهب إلى خدمة البوت → **Environment** → أضف:
   ```
   DATABASE_URL=<الرابط-الداخلي>
   ```

### 5. إعداد الجلسات

للحصول على ملفات الجلسة (`.session`) محلياً ثم نقلها:

```bash
# تشغيل البوت محلياً أول مرة للحصول على الجلسات
python main.py
# سيطلب رمز التحقق لكل حساب
# بعد نجاح الاتصال، ستحصل على ملف .session لكل حساب
```

للحصول على جلسة كـ string:

```python
from telethon import TelegramClient
from telethon.sessions import StringSession
import asyncio

async def get_session_string(api_id, api_hash, phone):
    client = TelegramClient(StringSession(), api_id, api_hash)
    await client.start(phone=phone)
    session_string = client.session.save()
    print(f"Session string: {session_string}")
    await client.disconnect()

# استخدمه لكل حساب
```

### 6. Health Check

بعد التشغيل، يمكنك التحقق من حالة البوت:

```bash
# Health endpoint
curl https://your-service-name.onrender.com/health

# Prometheus metrics
curl https://your-service-name.onrender.com/metrics
```

---

## الأوامر الإدارية

أرسل هذه الأوامر في شات الأدمن:

| الأمر | الوصف |
|-------|-------|
| `/help` | قائمة الأوامر |
| `/stats` | إحصائيات فورية |
| `/status` | حالة الحسابات |
| `/accounts` | تفاصيل الحسابات |
| `/health` | فحص صحة النظام |
| `/filter_stats` | إحصائيات محرك الفلترة |
| `/block <user_id>` | حظر مستخدم |
| `/unblock <user_id>` | رفع حظر مستخدم |
| `/purge` | تفريغ طابور المعالجة |

---

## محرك الفلترة (Filter Engine)

### المعمارية

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Prefilter  │───→│  Fast Path  │───→│  Fuzzy Path │
│ (Ultra-fast)│    │  (Trie)     │    │(RapidFuzz)  │
└─────────────┘    └─────────────┘    └─────────────┘
        │                                    │
        ↓                                    ↓
   [REJECT]                             [ACCEPT]
   too_few_words                         keyword_found
   too_many_emojis                       context_boost
   low_arabic_ratio                     urgency_bonus
   ...                                  ...
```

### الفئات

| الفئة | الوصف |
|-------|-------|
| `request` | كلمات الطلب المباشرة ("ابي حد يساعدني") |
| `request_context` | سياق أكاديمي ("رياضيات", "واجب", "بحث") |
| `indirect_request` | طلبات ضمنية ("ما فهمت الدرس") |
| `urgency` | إشارات الاستعجال ("بكره", "ضروري") |
| `ignore` | تحيات وكلمات عامة |
| `advertisement` | عبارات إعلانية |
| `education_providers` | مزودي خدمات تعليمية |
| `spam_patterns` | أنماط سبام معروفة |
| `emoji_advertisement` | إيموجيات إعلانية |
| `ad_blockers` | روابط وكلمات حظر |

---

## متغيرات البيئة

| المتغير | الوصف | الافتراضي |
|---------|-------|-----------|
| `TARGET_GROUP_ID` | ID المجموعة الهدف | - |
| `ADMIN_CHAT_ID` | ID شات الأدمن | - |
| `DB_TYPE` | نوع قاعدة البيانات | `sqlite` |
| `DATABASE_URL` | رابط PostgreSQL | - |
| `PROCESSING_WORKERS` | عدد عمال المعالجة | `3` |
| `PREFILTER_ENABLED` | تفعيل Prefilter | `true` |
| `PREFILTER_MIN_WORDS` | أقل عدد كلمات | `3` |
| `MAX_ALERTS_PER_MINUTE` | حد التنبيهات/دقيقة | `20` |
| `MAX_ALERTS_PER_HOUR` | حد التنبيهات/ساعة | `200` |
| `GC_INTERVAL` | فاصل جمع النفايات | `300` |
| `MEMORY_THRESHOLD_MB` | حد ذاكرة التنبيه | `512` |
| `PROMETHEUS_ENABLED` | تفعيل Prometheus | `false` |

---

## المراقبة والتنبيهات

### Prometheus Metrics

- `bot_uptime_seconds` - وقت التشغيل
- `bot_queue_size` - حجم الطابور
- `bot_monitors_connected` - عدد الحسابات المتصلة
- `bot_memory_usage_bytes` - استهلاك الذاكرة
- `bot_messages_processed` - الرسائل المعالجة
- `bot_messages_valid` - الرسائل الصالحة

### Health Check Endpoint

```json
{
  "status": "ok",
  "checks": {
    "database": "ok",
    "monitors_up": 6,
    "monitors_total": 6,
    "monitors_ok": true,
    "main_client": "up",
    "queue_size": 0,
    "queue_ok": true
  },
  "uptime": 3600,
  "queue_size": 0,
  "monitors": 6,
  "total_monitors": 6
}
```

---

## استكشاف الأخطاء

### المشكلة: البوت لا يبدأ

```bash
# التحقق من المتغيرات
cat accounts.env

# التحقق من قاعدة البيانات
python -c "from database import EnhancedDatabase; db = EnhancedDatabase(); import asyncio; asyncio.run(db.connect())"

# التحقق من المكتبات
pip list | grep -E "telethon|loguru|asyncpg|aiosqlite"
```

### المشكلة: FloodWait

- `Circuit Breaker` يتعامل مع هذا تلقائياً
- يزيد فترة الانتظار تصاعدياً
- يستأنف بعد فترة تعافي

### المشكلة: انقطاع الاتصال

- `ReconnectionManager` يحاول إعادة الاتصال تلقائياً
- Backoff تصاعدي مع jitter عشوائي
- للأخطاء غير القابلة للإصلاح: انتظار ساعة

---

## الترخيص

هذا المشروع خاص ويستخدم لأغراض تعليمية.

---

## الإصدار

**v8.0 RENDER EDITION** - 2026-07-06

المطور: بوت متقدم لمراقبة طلبات المساعدة الطلابية
