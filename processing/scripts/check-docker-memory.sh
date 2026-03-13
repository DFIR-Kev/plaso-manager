#!/usr/bin/env bash
# Script to check Docker memory settings and system memory
# Run this to understand current memory configuration before making changes

echo "=== System Memory ==="
free -h
echo ""

echo "=== Docker Memory Configuration ==="
echo "Checking if Docker daemon has memory limits..."
if command -v docker &> /dev/null; then
  # Check Docker info for memory-related settings
  docker info 2>/dev/null | grep -i memory || echo "No Docker memory limits found in docker info"
  echo ""
  
  # Check if there are any running containers with memory limits
  echo "Running containers with memory limits:"
  docker ps --format "table {{.Names}}\t{{.Status}}" 2>/dev/null | head -1
  docker ps --format "{{.Names}}" 2>/dev/null | while read -r container; do
    if [[ -n "$container" ]]; then
      mem_limit=$(docker inspect "$container" --format='{{.HostConfig.Memory}}' 2>/dev/null)
      if [[ "$mem_limit" != "0" && -n "$mem_limit" ]]; then
        echo "$container: $mem_limit bytes ($(numfmt --to=iec-i --suffix=B "$mem_limit" 2>/dev/null || echo "unknown"))"
      fi
    fi
  done
  echo ""
  
  # Check Docker system-wide memory settings
  echo "Docker system memory settings:"
  if [[ -f /etc/docker/daemon.json ]]; then
    echo "Found /etc/docker/daemon.json:"
    cat /etc/docker/daemon.json | grep -i memory || echo "  No memory settings found"
  else
    echo "No /etc/docker/daemon.json found (using defaults)"
  fi
else
  echo "Docker not found in PATH"
fi
echo ""

echo "=== Swap Status ==="
swapon --show 2>/dev/null || echo "No swap enabled"
echo ""

echo "=== Recommendations ==="
echo "1. If Docker has NO memory limits (default): MemoryError is from system/Python limits"
echo "2. If Docker HAS memory limits: Those limits may be too low"
echo "3. Check system memory usage during Plaso processing: 'watch -n 1 free -h'"
echo "4. For 128GB system with 25GB plaso files, consider:"
echo "   - Reducing TS_WINDOWS_L2T_WORKERS to 8-12"
echo "   - Adding system swap space (not Docker swap)"
echo "   - Monitoring actual memory usage during processing"
