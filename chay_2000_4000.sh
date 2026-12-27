#!/data/data/ai.antigem/files/usr/bin/sh
# Chạy tuần tự: 5 ván 2000xu (betId=6) → 5 ván 4000xu (betId=7)
cd "$(dirname "$0")"
export CARO_HOST=vh9.me

echo "════ GIAI DOAN 1/2: 5 ván 2000xu — bắt đầu $(date +%H:%M:%S) ════"
rm -f state.json
timeout 2700 env CARO_BET_ID=6 CARO_MAX_GAMES=5 python3 caro_bot.py > qemu_2000xu_5van_run3.log 2>&1
echo "[$(date +%H:%M:%S)] Giai đoạn 1 xong:"
grep -E 'Tỉ số|Đủ|Balance:' qemu_2000xu_5van_run3.log | tail -3

echo "════ GIAI DOAN 2/2: 5 ván 4000xu — bắt đầu $(date +%H:%M:%S) ════"
rm -f state.json
timeout 2700 env CARO_BET_ID=7 CARO_MAX_GAMES=5 python3 caro_bot.py > qemu_4000xu_5van_run3.log 2>&1
echo "[$(date +%H:%M:%S)] Giai đoạn 2 xong:"
grep -E 'Tỉ số|Đủ|Balance:' qemu_4000xu_5van_run3.log | tail -3
echo "════ HOÀN TẤT CẢ 10 VÁN — $(date +%H:%M:%S) ════"
