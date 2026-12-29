# سيرفر نَبْض الخاص — تخزين دائم بدون Supabase

خادم دردشة فورية مستقل لتطبيق **نَبْض** يعمل بـ **Node.js + WebSocket + PostgreSQL** (بدون Supabase وبدون أي تكلفة SMS).
**ينشئ الجداول تلقائياً** عند أول تشغيل — لا تحتاج تشغّل أي ملف SQL بيدك!

## الرفع الدائم مجاناً (حسابات ورسائل محفوظة للأبد)

### 1) احصل على قاعدة بيانات PostgreSQL مجانية ودائمة
- افتح **neon.tech** (مجاني بدون بطاقة، وما بيمسح البيانات) ← اعمل حساب ← أنشئ مشروع جديد **Create Project**.
- انسخ رابط الاتصال **`DATABASE_URL`** (يبدأ بـ `postgresql://...`).

### 2) ارفع الملفات على GitHub
ارفع محتويات مجلد `nabd_server` مباشرة في المجلد الرئيسي للمستودع:
- `package.json`
- `server.js`
- `render.yaml`
- `Dockerfile`
- `README.md`

### 3) شغّل السيرفر على Render.com (مجاني)
1. سجّل دخول في **render.com** بحساب GitHub.
2. اضغط **New → Web Service** واختر مستودعك.
3. تأكد من الإعدادات:
   - **Build Command:** `npm install`
   - **Start Command:** `node server.js`
   - **Health Check Path:** `/health`
4. من **Environment Variables** أضف متغير جديد:
   - Key: `DATABASE_URL`
   - Value: *(الرابط الذي نسخته من Neon)*
5. اضغط **Deploy**.
6. بعد ما يظهر **Live** افتح الرابط بالمتصفح — لازم تشوف شارة: **`تخزين دائم (PostgreSQL) ✅`**.

### التشغيل محلياً بدون PostgreSQL (للتجربة فقط)
```bash
npm install
npm start
```
بدون `DATABASE_URL` سيحفظ البيانات مؤقتاً في `data/nabd_db.json`.
