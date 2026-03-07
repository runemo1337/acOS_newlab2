import queue
import threading
import time
from collections import Counter

task_queue = queue.Queue(maxsize=10)

def producer(task_queue, consumer_count=1):
    with open("text.txt", "r", encoding="utf-8") as file:
        collector = []
        for line in file:
            collector.append(line)
            if len(collector) == 10:
                task_queue.put(" ".join(collector))
                collector = []
        if collector:
            task_queue.put(" ".join(collector))
        for i in range(consumer_count):
            task_queue.put(None)

class LetterCounter(threading.Thread):
    def __init__(self, wid, task_queue, all_results, lock):
        super().__init__()
        self.id = wid
        self.queue = task_queue
        self.results = all_results
        self.lock = lock
        self.processed = 0
        self.work_time = 0
        
    def run(self):
        while True:
            try:
                chunk = self.queue.get(timeout=1)
                
                if chunk is None:
                    break
                
                counts = self.count_letters(chunk)
                
                with self.lock:
                    self.results.append(counts)
                    self.processed += 1
                    print(f"  Поток {self.id} обработал кусок {self.processed}")
                    
            except queue.Empty:
                break

        self.work_time = time.time() - start_total
        print(f"Поток {self.id} завершил работу. Время: {self.work_time:.4f} сек.")
                
    def count_letters(self, text):
        counter = Counter()
        
        for ch in text.lower():
            if ch.isalpha():
                counter[ch] += 1
                
        return dict(counter)
    
def merge_results(results_list):
    final = Counter()
    
    for partial in results_list:
        final.update(partial)
        
    return final

if __name__ == "__main__":
    NUM_THREADS = 4
    all_results = []
    lock = threading.Lock()

    start_total = time.time()

    producer_thread = threading.Thread(target=producer, args=(task_queue, NUM_THREADS))
    producer_thread.start()

    threads = []
    for i in range(NUM_THREADS):
        t = LetterCounter(i+1, task_queue, all_results, lock)
        threads.append(t)
        t.start()
        print(f"Поток {i+1} запущен")

    producer_thread.join()
    for t in threads:
        t.join()

    start_merge = time.time()
    final_stats = merge_results(all_results)
    end_merge = time.time()
    
    end_total = time.time()

    print("\n" + "="*45)
    print("ОТЧЕТ О ВЫПОЛНЕНИИ:")
    print(f"Общее время работы программы: {end_total - start_total:.4f} сек.")
    print(f"Время компоновки (merge): {end_merge - start_merge:.6f} сек.")
    print("-" * 45)
    
    for t in threads:
        print(f"Поток-воркер {t.id}: работал {t.work_time:.4f} сек, обработал {t.processed} кусков.")
    
    print("-" * 45)
    print(f"Топ-5 букв: {final_stats.most_common(5)}")
    print("="*45)