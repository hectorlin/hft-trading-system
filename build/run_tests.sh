#!/bin/bash

# HFT Trading System Test Script
# This script runs the HFT server and client for testing

echo "=== HFT Trading System Test ==="
echo "Starting HFT Server..."

# Start server in background
/home/fedora/hft_20250917/build/hft_server &
SERVER_PID=$!

# Wait for server to start
sleep 2

echo "Starting HFT Client..."
# Start client
/home/fedora/hft_20250917/build/hft_client 127.0.0.1 8888 &
CLIENT_PID=$!

# Wait for test to run
sleep 10

echo "Stopping test..."
# Kill processes
kill $CLIENT_PID 2>/dev/null
kill $SERVER_PID 2>/dev/null

echo "Test completed!"
