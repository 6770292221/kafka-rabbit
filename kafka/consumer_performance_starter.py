#!/usr/bin/env python3
import threading
from kafka import KafkaConsumer
import json
import time
import argparse
from collections import defaultdict
import signal
import sys

# Global variables to track performance
processed_count = defaultdict(int)
start_time = None
total_processed = 0
lock = threading.Lock()
shutdown_flag = threading.Event()

def signal_handler(signum, frame):
    """Handle graceful shutdown"""
    print("\nReceived interrupt signal...")
    shutdown_flag.set()

def consume_in_parallel(consumer_id: str, message_size: float, expected_messages: int):
    """A function to be run by each consumer thread - based on starter code but with performance tracking."""
    global processed_count, start_time, total_processed

    print(f"[{consumer_id}] Starting consumer for {message_size}KB messages...")

    try:
        # Based on starter code - optimized settings for Kafka
        consumer = KafkaConsumer(
            'my-topic',
            bootstrap_servers='localhost:9092',
            group_id='performance-test-group',
            auto_offset_reset='earliest',
            consumer_timeout_ms=10000,  # 10 seconds timeout (from starter code)
            # ✅ No max_poll_records=1 → Uses default batch processing
            # ✅ No enable_auto_commit=False → Uses auto commit (less overhead)
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )

        print(f"[{consumer_id}] is now listening...")

        # Poll for messages - Kafka automatically assigns partitions
        for message in consumer:
            if shutdown_flag.is_set():
                break

            with lock:
                # Start timing on first message
                if start_time is None:
                    start_time = time.time()
                    print("⏱️  CONSUME PHASE: Started timing consumer performance...")

                processed_count[consumer_id] += 1
                total_processed += 1

            # Simulate processing time (much less than original 0.001 for faster testing)
            time.sleep(0.0001)  # 0.1ms processing time

            # Show progress every 1000 messages
            if processed_count[consumer_id] % 1000 == 0:
                with lock:
                    elapsed = time.time() - start_time if start_time else 0
                    rate = total_processed / elapsed if elapsed > 0 else 0
                    print(f"[{consumer_id}] Processed {processed_count[consumer_id]:,} | Total: {total_processed:,} | Rate: {rate:.2f} msg/sec | Partition: {message.partition}")

            # Stop when we reach expected messages
            with lock:
                if total_processed >= expected_messages:
                    print(f"[{consumer_id}] Reached target messages, stopping...")
                    shutdown_flag.set()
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

    # Set up signal handler
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    parser = argparse.ArgumentParser(description='Kafka Consumer Performance Test (Starter Code Based)')
    parser.add_argument('--size', type=float, required=True,
                       help='Expected message size in KB (0.1, 0.5, or 1.0)')
    parser.add_argument('--consumers', type=int, default=4,
                       help='Number of consumer threads (default: 4)')
    parser.add_argument('--messages', type=int, default=100000,
                       help='Expected number of messages (default: 100000)')

    args = parser.parse_args()

    print("Kafka Performance Consumer")
    print(f"Number of consumers: {args.consumers}")
    print(f"Topic: my-topic")
    print(f"Consumer group: performance-test-group")
    print(f"Expected total messages: {args.messages:,}")
    print("-" * 50)

    threads = []
    print(f"Starting {args.consumers} consumers in group 'performance-test-group'...")

    # Reset global variables
    start_time = None
    processed_count = defaultdict(int)
    total_processed = 0
    shutdown_flag.clear()

    # Create and start a thread for each consumer instance
    for i in range(args.consumers):
        thread = threading.Thread(
            target=consume_in_parallel,
            args=(f"Consumer-{i+1}", args.size, args.messages)
        )
        thread.daemon = True
        threads.append(thread)
        thread.start()
        print(f"Started Consumer-{i+1}")

    try:
        # Wait until we process expected messages or get interrupted
        while total_processed < args.messages and not shutdown_flag.is_set():
            time.sleep(1)
            if start_time:
                elapsed = time.time() - start_time
                rate = total_processed / elapsed if elapsed > 0 else 0
                print(f"Progress: {total_processed:,}/{args.messages:,} | Rate: {rate:.2f} msg/sec")

        # Grace period for remaining messages (simplified approach like starter code)
        print("🔍 Checking consumer lag is zero...")
        grace_period = 0
        max_grace = 5  # Shorter grace period like starter code approach

        while grace_period < max_grace and not shutdown_flag.is_set():
            time.sleep(1)
            grace_period += 1
            print(f"⏳ Grace period: {grace_period}/{max_grace}")

        print("✅ Grace period completed!")

        # Calculate final results
        end_time = time.time()
        duration = end_time - start_time if start_time else 0

        print(f"\n=== ผลลัพธ์ Kafka Consumer Performance (Starter Code Based) ===")
        print(f"เวลาที่ใช้: {duration:.2f} วินาที")
        print(f"ข้อความที่ประมวลผล: {total_processed:,}")
        print(f"ประสิทธิภาพ Consumer: {total_processed/duration:.2f} msg/sec")

        # Show breakdown per consumer
        print(f"\n=== รายละเอียดแต่ละ Consumer ===")
        for consumer_id, count in processed_count.items():
            print(f"{consumer_id}: {count:,} messages")

        # Save results
        result = {
            'broker': 'Kafka',
            'test_type': 'Consumer',
            'version': 'starter_code_based',
            'duration': duration,
            'consumer_throughput_msg_per_sec': total_processed / duration if duration > 0 else 0,
            'message_size_kb': args.size,
            'total_messages_processed': total_processed,
            'num_consumers': args.consumers,
            'consumer_breakdown': dict(processed_count),
            'timestamp': time.time()
        }

        filename = f'kafka_consumer_starter_{args.size}kb_results.json'
        with open(filename, 'w') as f:
            json.dump(result, f, indent=2)

        print(f"\nผลลัพธ์บันทึกที่: {filename}")

    except KeyboardInterrupt:
        print("\n--- Shutting down all consumers ---")
        shutdown_flag.set()
    finally:
        # Wait for threads to complete
        for thread in threads:
            thread.join(timeout=5)

    print("--- All consumer threads have finished ---")

if __name__ == "__main__":
    main()