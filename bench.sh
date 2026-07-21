#!/bin/bash
ITERATIONS=10
INPUT="dummy_large.tsv"
OUTPUT="dummy_large.nt"
THREADS=2

# Build the project
cargo build --release

echo "Running $ITERATIONS iterations with $THREADS threads..."

total_real=0
total_cpu=0

for i in $(seq 1 $ITERATIONS); do
    # Use /usr/bin/time to get detailed stats
    result=$(/usr/bin/time -f "%e %P" target/release/tbrdf gene-abundances --input $INPUT --output $OUTPUT --threads $THREADS 2>&1 > /dev/null)
    real=$(echo $result | cut -d' ' -f1)
    cpu_perc=$(echo $result | cut -d' ' -f2 | sed 's/%//')
    
    total_real=$(echo "$total_real + $real" | bc)
    total_cpu=$(echo "$total_cpu + $cpu_perc" | bc)
    
    if (( i % 10 == 0 )); then
        echo "Completed $i iterations..."
    fi
done

avg_real=$(echo "scale=3; $total_real / $ITERATIONS" | bc)
avg_cpu=$(echo "scale=0; $total_cpu / $ITERATIONS" | bc)

echo "Average Real Time: ${avg_real}s"
echo "Average CPU Usage: ${avg_cpu}%"
