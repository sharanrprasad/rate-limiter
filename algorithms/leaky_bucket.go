package algorithms

// This is the most complex of the three rate limiting algorithms.
// It simulates a leaky bucket that processes requests at a constant rate.
// Incoming requests are added to the bucket, and if the bucket overflows, requests are rejected.
// The bucket leaks at a steady rate, allowing new requests to be accepted over time.

// How Leaky Bucket Works
// Think of it as a bucket that:
// Holds requests (up to a maximum capacity)
// Leaks requests at a constant rate
// Each incoming request is added to the bucket
// Requests are allowed only if the bucket is not full
