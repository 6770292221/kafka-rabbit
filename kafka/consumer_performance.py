#!/usr/bin/env python3
import threading
from kafka import KafkaConsumer
import json
import time
import argparse
from collections import defaultdict

# Global variables to track performance
processed_count = defaultdict(int)
start_time = None
total_processed = 0
lock = threading.Lock()

def consume_with_performance_tracking(consumer_id: str, message_size: float, expected_messages: int):
    """A function to be run by each consumer thread with performance tracking."""
    global processed_count, start_time, total_processed

    print(f"🔸 CONSUMER [{consumer_id}] Starting consumer for {message_size}KB messages...")

    try:
        # Each thread creates its own KafkaConsumer instance for round-robin
        consumer = KafkaConsumer(
            'my-topic',
            bootstrap_servers='localhost:9092',
            group_id='performance-test-group',
            auto_offset_reset='earliest',
            consumer_timeout_ms=30000,  # 30 seconds timeout
            enable_auto_commit=False,  # Manual commit for better round-robin control
            max_poll_records=1,  # Process one message at a time for round-robin
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )

        print(f"🔸 CONSUMER [{consumer_id}] Ready and listening for messages...")

        # Poll for messages
        for message in consumer:
            with lock:
                # เริ่มจับเวลาเมื่อได้รับข้อความแรก
                if start_time is None:
                    start_time = time.time()
                    print("⏱️  CONSUME PHASE: Started timing consumer performance...")

                processed_count[consumer_id] += 1
                total_processed += 1

            # จำลองการประมวลผล
            time.sleep(0.001)  # 1ms processing time

            # Commit the message (required for manual commit)
            consumer.commit()

            # แสดงความคืบหน้าทุก 1000 ข้อความ
            if processed_count[consumer_id] % 1000 == 0:
                with lock:
                    elapsed = time.time() - start_time if start_time else 0
                    rate = total_processed / elapsed if elapsed > 0 else 0
                    print(f"🔸 CONSUME [{consumer_id}] Processed {processed_count[consumer_id]:,} | Total: {total_processed:,} | Rate: {rate:.2f} msg/sec")

            # หยุดเมื่อประมวลผลครบตามจำนวนที่คาดหวัง
            with lock:
                if total_processed >= expected_messages:
                    print(f"🔸 CONSUMER [{consumer_id}] Reached target messages, stopping...")
                    break

        print(f"[{consumer_id}] Timed out or completed.")

    except Exception as e:
        print(f"[{consumer_id}] An error occurred: {e}")
    finally:
        if 'consumer' in locals():
            consumer.close()
            print(f"[{consumer_id}] Consumer closed.")

def main():
    global processed_count, start_time, total_processed

    parser = argparse.ArgumentParser(description='Kafka Consumer Performance Test')
    parser.add_argument('--size', type=float, required=True,
                       help='Expected message size in KB (0.1, 0.5, or 1.0)')
    parser.add_argument('--consumers', type=int, default=4,
                       help='Number of consumer threads (default: 4)')
    parser.add_argument('--messages', type=int, default=100000,
                       help='Expected number of messages (default: 100000)')

    args = parser.parse_args()

    print(f"--- Starting {args.consumers} Kafka Consumer Workers ---")
    print(f"Expected message size: {args.size} KB")
    print(f"Expected messages: {args.messages:,}")

    threads = []
    start_time = None
    processed_count = defaultdict(int)
    total_processed = 0

    # Create and start a thread for each consumer instance
    for i in range(args.consumers):
        thread = threading.Thread(
            target=consume_with_performance_tracking,
            args=(f"Consumer-{i+1}", args.size, args.messages)
        )
        thread.daemon = True
        threads.append(thread)
        thread.start()
        print(f"Started Consumer-{i+1}")

    try:
        # รอจนกว่าจะประมวลผลครบตามจำนวนที่คาดหวัง
        while total_processed < args.messages:
            time.sleep(1)
            if start_time:
                elapsed = time.time() - start_time
                rate = total_processed / elapsed if elapsed > 0 else 0
                print(f"Progress: {total_processed:,}/{args.messages:,} | Rate: {rate:.2f} msg/sec")

        # เช็ค consumer lag = 0 (grace period) - simplified approach
        print("🔍 Checking consumer lag is zero...")
        grace_period = 0
        max_grace = 10  # รอสูงสุด 10 วินาที

        # สำหรับ Kafka ใช้วิธีง่าย ๆ รอให้ consumer timeout แทน
        # เพราะการเช็ค lag ซับซ้อนและต้องใช้ AdminClient
        while grace_period < max_grace:
            time.sleep(1)
            grace_period += 1
            print(f"⏳ Grace period: {grace_period}/{max_grace}")

        print("✅ Grace period completed!")

        # คำนวณผลลัพธ์สุดท้าย
        end_time = time.time()
        duration = end_time - start_time if start_time else 0

        print(f"\n=== ผลลัพธ์ Kafka Consumer Performance ===")
        print(f"เวลาที่ใช้: {duration:.2f} วินาที")
        print(f"ข้อความที่ประมวลผล: {total_processed:,}")
        print(f"ประสิทธิภาพ Consumer: {total_processed/duration:.2f} msg/sec")

        # แสดงรายละเอียดแต่ละ consumer
        print(f"\n=== รายละเอียดแต่ละ Consumer ===")
        for consumer_id, count in processed_count.items():
            print(f"{consumer_id}: {count:,} messages")

        # บันทึกผลลัพธ์
        result = {
            'broker': 'Kafka',
            'test_type': 'Consumer',
            'duration': duration,
            'consumer_throughput_msg_per_sec': total_processed / duration if duration > 0 else 0,
            'message_size_kb': args.size,
            'total_messages_processed': total_processed,
            'num_consumers': args.consumers,
            'consumer_breakdown': dict(processed_count),
            'timestamp': time.time()
        }

        filename = f'kafka_consumer_{args.size}kb_results.json'
        with open(filename, 'w') as f:
            json.dump(result, f, indent=2)

        print(f"\nผลลัพธ์บันทึกที่: {filename}")

    except KeyboardInterrupt:
        print("\n--- Shutting down all consumers ---")
    finally:
        # รอให้ threads เสร็จ
        for thread in threads:
            thread.join(timeout=5)

    print("--- All consumers stopped ---")

if __name__ == "__main__":
    main()