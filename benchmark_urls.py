import time
import sys
import importlib

def benchmark():
    start_time = time.time()
    import get_funds_urls
    end_time = time.time()
    print(f"Elapsed time: {end_time - start_time:.2f} seconds")

if __name__ == "__main__":
    benchmark()
