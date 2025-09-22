#!/usr/bin/env python3
from kafka import KafkaProducer
import json
import time
import argparse
import sys

def create_message(size_kb, message_id):
    """สร้างข้อความตามขนาดที่กำหนด"""
    # สร้างข้อความพื้นฐาน
    base_message = {
        "id": message_id,
        "timestamp": time.time(),
        "size_kb": size_kb,
        "data": ""
    }

    # คำนวณขนาดที่เหลือสำหรับ data field
    base_size = len(json.dumps(base_message).encode('utf-8'))
    target_size = int(size_kb * 1024)
    data_size = max(0, target_size - base_size)

    # สร้างข้อมูลแบบ padding
    base_message["data"] = "x" * data_size

    return base_message

def main():
    parser = argparse.ArgumentParser(description='Kafka Performance Producer')
    parser.add_argument('--size', type=float, required=True,
                       help='Message size in KB (0.1, 0.5, or 1.0)')
    parser.add_argument('--messages', type=int, default=100000,
                       help='Number of messages (default: 100000)')
    parser.add_argument('--host', type=str, default='localhost:9092',
                       help='Kafka host (default: localhost:9092)')

    args = parser.parse_args()

    print(f"🔶 === Kafka PRODUCER Performance Test ===")
    print(f"Message size: {args.size} KB")
    print(f"Total messages: {args.messages:,}")
    print(f"Host: {args.host}")
    print()

    try:
        # สร้าง Kafka Producer
        producer = KafkaProducer(
            bootstrap_servers=[args.host],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            batch_size=16384,
            linger_ms=10,
            buffer_memory=33554432
        )

        topic_name = 'my-topic'
        print(f"🔶 PRODUCE PHASE: เริ่มส่งข้อความ {args.messages:,} ข้อความ...")

        start_time = time.time()

        # ส่งข้อความ
        for i in range(args.messages):
            message = create_message(args.size, i)

            # ส่งข้อความแบบ round-robin (Kafka จะกระจายไปยัง partitions อัตโนมัติ)
            producer.send(topic_name, value=message)

            # แสดงความคืบหน้า
            if (i + 1) % 10000 == 0:
                elapsed = time.time() - start_time
                rate = (i + 1) / elapsed
                print(f"🔶 PRODUCE: ส่งแล้ว {i+1:,} ข้อความ | ความเร็ว: {rate:.2f} msg/sec")

        # รอให้ส่งเสร็จหมด
        producer.flush()

        end_time = time.time()
        duration = end_time - start_time

        # คำนวณประสิทธิภาพ
        throughput_msg_per_sec = args.messages / duration
        total_size_mb = (args.messages * args.size) / 1024
        throughput_mb_per_sec = total_size_mb / duration

        # แสดงผลลัพธ์
        print(f"\n🔶 === ผลลัพธ์ Kafka PRODUCER ===")
        print(f"เวลาที่ใช้: {duration:.2f} วินาที")
        print(f"ข้อความต่อวินาที: {throughput_msg_per_sec:.2f} msg/sec")
        print(f"ข้อมูลต่อวินาที: {throughput_mb_per_sec:.2f} MB/sec")
        print(f"ขนาดข้อความ: {args.size} KB")
        print(f"จำนวนข้อความทั้งหมด: {args.messages:,}")
        print(f"ขนาดข้อมูลรวม: {total_size_mb:.2f} MB")

        producer.close()

        # บันทึกผลลัพธ์
        result = {
            'broker': 'Kafka',
            'test_type': 'Producer',
            'duration': duration,
            'throughput_msg_per_sec': throughput_msg_per_sec,
            'throughput_mb_per_sec': throughput_mb_per_sec,
            'message_size_kb': args.size,
            'total_messages': args.messages,
            'total_size_mb': total_size_mb,
            'timestamp': time.time()
        }

        filename = f'kafka_producer_{args.size}kb_results.json'
        with open(filename, 'w') as f:
            json.dump(result, f, indent=2)

        print(f"\nผลลัพธ์บันทึกที่: {filename}")

    except Exception as e:
        print(f"เกิดข้อผิดพลาด: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()