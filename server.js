const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();

app.use(cors({
    origin: "*",
    methods: ["GET", "POST"]
}));

const server = http.createServer(app);
const io = new Server(server, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"]
    },
    maxHttpBufferSize: 1e8, // ขยายขนาดรับข้อมูลเป็น 100MB
    pingTimeout: 60000,     // เพิ่มเวลายอมรับการเชื่อมต่อช้าเป็น 60 วินาที ป้องกันเซิร์ฟเวอร์เตะออก
    pingInterval: 25000
});

// กำหนดจำนวนเครื่องสแกนสูงสุด
const MAX_SCANNERS = 3;

let scannerCount = 0;
let scanHistory = []; // ตัวแปรเก็บประวัติการสแกนทั้งหมดใน RAM
let memberDatabase = []; // ฐานข้อมูลรายชื่อ (รับมาจากหน้าจอ PC)
const pendingSyncScanners = new Set(); // มือถือที่รอดึงข้อมูลจาก PC

io.on('connection', (socket) => {
    console.log('✅ Connected:', socket.id);

    socket.on('register_role', (role) => {
        if (role === 'scanner') {
            
            // --- เพิ่มระบบป้องกันเครื่องสแกนเกินกำหนด ---
            if (scannerCount >= MAX_SCANNERS) {
                console.log(`⛔ ปฏิเสธการเชื่อมต่อจาก ${socket.id} (เครื่องสแกนเต็ม ${MAX_SCANNERS} เครื่องแล้ว)`);
                
                // (ตัวเลือกเสริม) ส่งข้อความแจ้งเตือนกลับไปยังมือถือเครื่องนั้นก่อนเตะออก
                socket.emit('connection_rejected', { 
                    message: `ระบบเต็ม จำกัดการใช้งานที่ ${MAX_SCANNERS} เครื่อง` 
                });
                
                // สั่งตัดการเชื่อมต่อทันที
                socket.disconnect(true);
                return; // หยุดการทำงาน ไม่ต้องลงทะเบียนต่อ
            }
            // ----------------------------------------

            socket.role = 'scanner';
            scannerCount++;
            console.log(`📱 Scanner connected! Total scanners: ${scannerCount}`);
            io.emit('scanner_status', scannerCount);
            
            // ทันทีที่มือถือออนไลน์ ให้สาดประวัติทั้งหมดกลับไปให้เครื่องนั้นทันที
            socket.emit('sync_history', scanHistory);
            
        } else if (role === 'dashboard') {
            socket.role = 'dashboard';
            socket.emit('scanner_status', scannerCount);
        }
    });

    // 1. รับฐานข้อมูลรายชื่อจากหน้าจอ PC (แบบก้อนเดียว เผื่อไว้รองรับโค้ดเก่า)
    socket.on('sync_database', (db) => {
        if (Array.isArray(db)) {
            memberDatabase = db;
            console.log(`📥 Full Database synced to server: ${db.length} records`);
        }
    });

    // 2. รับคำสั่งเริ่มส่งฐานข้อมูล (แบบแบ่งก้อน)
    socket.on('sync_database_start', () => {
        memberDatabase = []; // ล้างของเก่าทิ้งเตรียมรับของใหม่
        console.log('📥 Starting chunked database sync...');
    });

    // 3. รับฐานข้อมูลรายชื่อย่อยๆ (Chunk) ลดภาระแบนด์วิดท์
    socket.on('sync_database_chunk', (chunk) => {
        if (Array.isArray(chunk)) {
            memberDatabase.push(...chunk);
        }
    });

    // 4. รับคำสั่งสิ้นสุดการส่งฐานข้อมูล
    socket.on('sync_database_end', () => {
        console.log(`✅ Database sync complete: ${memberDatabase.length} records total`);
    });

    // รับคำค้นหาชื่อจากมือถือ
    socket.on('search_member', (keyword) => {
        // console.log(`🔍 Search request: "${keyword}"`); // ปิด log ไว้เพื่อไม่ให้หน้าต่างรก
        
        if (!keyword || typeof keyword !== 'string' || memberDatabase.length === 0) {
            if (memberDatabase.length === 0) console.log('⚠️ Database is empty! Please make sure PC is online.');
            socket.emit('search_result', []);
            return;
        }
        
        // ตัดช่องว่างออก เพื่อให้ค้นหาง่ายขึ้นแม้พิมพ์ชื่อติดกับนามสกุล
        const searchStr = keyword.toLowerCase().replace(/\s+/g, '');
        
        // ค้นหาทั้งชื่อและรหัส (จำกัด 10 รายการ)
        const results = memberDatabase
            .filter(m => {
                const nameMatch = m.fullName && m.fullName.toLowerCase().replace(/\s+/g, '').includes(searchStr);
                const idMatch = m.id && m.id.includes(searchStr);
                return nameMatch || idMatch;
            })
            .slice(0, 10); 
            
        socket.emit('search_result', results);
    });

    socket.on('scan_data', (data) => {
        console.log('📷 Incoming Scan:', data);
        
        // เช็คว่ามีข้อมูลนี้ในประวัติเซิร์ฟเวอร์หรือยัง ป้องกันข้อมูลซ้ำซ้อน
        const exists = scanHistory.some(item => item.id === data.id && item.type === data.type);
        if (!exists) {
            // แนบ Timestamp สำหรับจัดเรียงไปด้วย
            if (!data.sortTime) data.sortTime = Date.now();
            scanHistory.push(data);
        }

        // กระจายให้ทุกเครื่อง (PC และ มือถืออื่นๆ)
        io.emit('new_scan', data);
    });

    // รับคำสั่งล้างข้อมูล (เผื่อกดเริ่มใหม่จากหน้าจอ PC)
    socket.on('clear_data', () => {
        scanHistory = [];
        console.log('🧹 Data cleared from server memory');
    });

    // ลบรายการเฉพาะบุคคล (ตามเลขสมาชิก + วันที่)
    socket.on('delete_attendee', ({ id, date }) => {
        if (!id || !date) return;

        const cleanId = id.replace(/[-\s]/g, '').trim();
        const getTodayStr = () => new Date().toLocaleDateString('en-CA', { timeZone: 'Asia/Bangkok' });

        scanHistory = scanHistory.filter(item => {
            const itemId = (item.id || '').replace(/[-\s]/g, '').trim();
            if (itemId !== cleanId) return true;
            const itemDate = item.date || getTodayStr();
            return itemDate !== date;
        });

        io.emit('attendee_deleted', { id: cleanId, date });
        console.log(`🗑️ Deleted attendee: ${cleanId} on ${date}`);
    });

    // มือถือขอดึงข้อมูลจากจอ PC
    socket.on('request_pc_sync', () => {
        if (socket.role !== 'scanner') return;

        pendingSyncScanners.add(socket.id);
        io.emit('dashboard_sync_request');
        console.log(`📲 Scanner ${socket.id} requested sync from PC`);

        setTimeout(() => {
            if (!pendingSyncScanners.has(socket.id)) return;
            pendingSyncScanners.delete(socket.id);
            socket.emit('sync_history', scanHistory);
            socket.emit('sync_from_pc_result', {
                success: true,
                totalRecords: scanHistory.length,
                attendeeCount: 0,
                pcOnline: false
            });
            console.log(`⏱️ PC sync timeout — sent server cache (${scanHistory.length} records) to scanner`);
        }, 3000);
    });

    // จอ PC ส่งข้อมูลเสร็จแล้ว
    socket.on('dashboard_sync_complete', (data) => {
        if (socket.role !== 'dashboard') return;

        pendingSyncScanners.forEach(scannerId => {
            const scannerSocket = io.sockets.sockets.get(scannerId);
            if (scannerSocket) {
                scannerSocket.emit('sync_history', scanHistory);
                scannerSocket.emit('sync_from_pc_result', {
                    success: true,
                    totalRecords: scanHistory.length,
                    attendeeCount: data?.attendeeCount || 0,
                    pcOnline: true
                });
            }
        });
        pendingSyncScanners.clear();
        console.log(`✅ PC sync complete — pushed to ${data?.attendeeCount || 0} attendees`);
    });

    socket.on('disconnect', () => {
        pendingSyncScanners.delete(socket.id);
        console.log('❌ Disconnected:', socket.id);
        if (socket.role === 'scanner') {
            scannerCount--;
            if(scannerCount < 0) scannerCount = 0;
            console.log(`📱 Scanner disconnected! Total scanners: ${scannerCount}`);
            io.emit('scanner_status', scannerCount);
        }
    });
});

app.get('/', (req, res) => {
    res.send(`Scanner Backend is Running! 🚀<br>Current records: ${scanHistory.length}<br>Database entries: ${memberDatabase.length}`);
});

const PORT = process.env.PORT || 4000;

server.listen(PORT, '0.0.0.0', () => {
    console.log(`🚀 Server is live on port ${PORT}`);
});