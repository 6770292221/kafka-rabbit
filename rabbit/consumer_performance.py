#!/usr/bin/env python
import pika
import time
import threading
import json
import argparse
from collections import defaultdict

# Global variables to track performance
processed_count = defaultdict(int)
start_time = None
total_processed = 0
lock = threading.Lock()

def worker_process(worker_id, message_size):
    """ฟังก์ชันสำหรับแต่ละ worker thread ที่วัดประสิทธิภาพ"""
    global processed_count, start_time, total_processed

    print(f"🔹 CONSUMER [{worker_id}] Starting consumer for {message_size}KB messages...")

    try:
        # แต่ละ thread สร้าง connection ของตัวเอง
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host='localhost'))
        channel = connection.channel()

        # สร้าง queue (durable=True เพื่อความเสถียร)
        queue_name = 'task_queue'
        channel.queue_declare(queue=queue_name, durable=True)

        print(f"🔹 CONSUMER [{worker_id}] Ready and waiting for messages...")

        def callback(ch, method, properties, body):
            global processed_count, start_time, total_processed

            try:
                # แปลง JSON ถ้าเป็นไปได้
                try:
                    message_data = json.loads(body.decode())
                    message_id = message_data.get('id', 'unknown')
                except:
                    message_id = 'unknown'

                # เริ่มจับเวลาเมื่อได้รับข้อความแรก
                with lock:
                    if start_time is None:
                        start_time = time.time()
                        print("⏱️  CONSUME PHASE: Started timing consumer performance...")

                    processed_count[worker_id] += 1
                    total_processed += 1

                # จำลองการประมวลผล (อาจจะมีบางงานที่ต้องทำ)
                # เพื่อให้เหมือนสถานการณ์จริง ให้ sleep เล็กน้อย
                time.sleep(0.001)  # 1ms processing time

                # แสดงความคืบหน้าทุก 1000 ข้อความ
                if processed_count[worker_id] % 1000 == 0:
                    with lock:
                        elapsed = time.time() - start_time if start_time else 0
                        rate = total_processed / elapsed if elapsed > 0 else 0
                        print(f"🔹 CONSUME [{worker_id}] Processed {processed_count[worker_id]:,} | Total: {total_processed:,} | Rate: {rate:.2f} msg/sec")

                # ส่ง acknowledgment
                ch.basic_ack(delivery_tag=method.delivery_tag)

            except Exception as e:
                print(f"[{worker_id}] Error processing message: {e}")
                # ปฏิเสธข้อความและไม่ requeue
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        # กำหนดให้ worker รับข้อความทีละ 1 ข้อความ (fair dispatch)
        channel.basic_qos(prefetch_count=1)

        # เริ่มรับข้อความ
        channel.basic_consume(queue=queue_name, on_message_callback=callback)

        print(f"🔹 CONSUMER [{worker_id}] Ready to consume messages")
        channel.start_consuming()

    except KeyboardInterrupt:
        print(f"[{worker_id}] Interrupted")
        try:
            channel.stop_consuming()
            connection.close()
        except:
            pass
    except Exception as e:
        print(f"[{worker_id}] Error: {e}")
    finally:
        try:
            connection.close()
        except:
            pass
        print(f"[{worker_id}] Consumer stopped")

def main():
    global processed_count, start_time, total_processed

    parser = argparse.ArgumentParser(description='RabbitMQ Consumer Performance Test')
    parser.add_argument('--size', type=float, required=True,
                       help='Expected message size in KB (0.1, 0.5, or 1.0)')
    parser.add_argument('--workers', type=int, default=4,
                       help='Number of worker threads (default: 4)')
    parser.add_argument('--messages', type=int, default=100000,
                       help='Expected number of messages (default: 100000)')

    args = parser.parse_args()

    print(f"--- Starting {args.workers} RabbitMQ Consumer Workers ---")
    print(f"Expected message size: {args.size} KB")
    print(f"Expected messages: {args.messages:,}")

    threads = []
    start_time = None
    processed_count = defaultdict(int)
    total_processed = 0

    # สร้างและเริ่ม worker threads
    for i in range(args.workers):
        worker_thread = threading.Thread(
            target=worker_process,
            args=(f"Consumer-{i+1}", args.size)
        )
        worker_thread.daemon = True
        threads.append(worker_thread)
        worker_thread.start()
        print(f"Started Consumer-{i+1}")

    try:
        # รอจนกว่าจะประมวลผลครบตามจำนวนที่คาดหวัง
        while total_processed < args.messages:
            time.sleep(1)
            if start_time:
                elapsed = time.time() - start_time
                rate = total_processed / elapsed if elapsed > 0 else 0
                print(f"Progress: {total_processed:,}/{args.messages:,} | Rate: {rate:.2f} msg/sec")

        # เช็คว่า queue ว่างจริงหรือไม่ (grace period)
        print("🔍 Checking queue is completely empty...")
        grace_period = 0
        max_grace = 10  # รอสูงสุด 10 วินาที

        while grace_period < max_grace:
            # สร้าง connection ใหม่เพื่อเช็ค queue depth
            check_connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
            check_channel = check_connection.channel()

            # เช็คจำนวน message ใน queue
            method = check_channel.queue_declare(queue='task_queue', durable=True, passive=True)
            message_count = method.method.message_count

            check_connection.close()

            if message_count == 0:
                print("✅ Queue is completely empty!")
                break
            else:
                print(f"⏳ Queue still has {message_count} messages, waiting...")
                time.sleep(1)
                grace_period += 1

        if grace_period >= max_grace:
            print(f"⚠️  Grace period expired, stopping with {message_count} messages remaining")

        # คำนวณผลลัพธ์สุดท้าย
        end_time = time.time()
        duration = end_time - start_time if start_time else 0

        print(f"\n=== ผลลัพธ์ RabbitMQ Consumer Performance ===")
        print(f"เวลาที่ใช้: {duration:.2f} วินาที")
        print(f"ข้อความที่ประมวลผล: {total_processed:,}")
        print(f"ประสิทธิภาพ Consumer: {total_processed/duration:.2f} msg/sec")

        # แสดงรายละเอียดแต่ละ worker
        print(f"\n=== รายละเอียดแต่ละ Consumer ===")
        for worker_id, count in processed_count.items():
            print(f"{worker_id}: {count:,} messages")

        # บันทึกผลลัพธ์
        result = {
            'broker': 'RabbitMQ',
            'test_type': 'Consumer',
            'duration': duration,
            'consumer_throughput_msg_per_sec': total_processed / duration if duration > 0 else 0,
            'message_size_kb': args.size,
            'total_messages_processed': total_processed,
            'num_consumers': args.workers,
            'worker_breakdown': dict(processed_count),
            'timestamp': time.time()
        }

        filename = f'rabbitmq_consumer_{args.size}kb_results.json'
        with open(filename, 'w') as f:
            json.dump(result, f, indent=2)

        print(f"\nผลลัพธ์บันทึกที่: {filename}")

    except KeyboardInterrupt:
        print("\n--- Shutting down all consumers ---")
    finally:
        # ไม่ต้องรอ threads เพราะเป็น daemon threads
        pass

    print("--- All consumers stopped ---")

if __name__ == '__main__':
    main()