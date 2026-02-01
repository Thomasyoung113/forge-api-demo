#!/usr/bin/env python3
"""
Streaming example for the Forge API by Nous Research.

This demonstrates how to use Server-Sent Events (SSE) to stream
completion responses in real-time, rather than polling for results.
"""

import os
import sys
import argparse
import logging
import requests

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def stream_completion(prompt: str, reasoning_speed: str = "medium", api_key: str = None):
    """
    Stream a completion response from the Forge API using Server-Sent Events.
    
    Args:
        prompt: The prompt to send to the API
        reasoning_speed: The reasoning preset (fast/medium/slow)
        api_key: Your Forge API key
    """
    completion_url = "https://forge-api.nousresearch.com/v1/asyncplanner/completions"
    
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Accept": "text/event-stream",
        "Cache-Control": "no-cache",
    }
    
    payload = {
        "prompt": prompt,
        "reasoning_speed": reasoning_speed,
        "stream": True,
    }
    
    logger.info(f"Starting streaming completion with prompt: {prompt}")
    
    try:
        with requests.post(
            completion_url,
            json=payload,
            headers=headers,
            stream=True,
            timeout=300
        ) as response:
            response.raise_for_status()
            
            # Process the streaming response
            for line in response.iter_lines(decode_unicode=True):
                if line:
                    # SSE format: lines starting with "data: " contain the payload
                    if line.startswith("data: "):
                        data = line[6:]  # Remove "data: " prefix
                        
                        # Check for stream end signal
                        if data == "[DONE]":
                            logger.info("Stream completed.")
                            break
                        
                        # Print the streamed content
                        print(data, end="", flush=True)
                    elif line.startswith("event: "):
                        # Handle event type if needed
                        event_type = line[7:]
                        logger.debug(f"Event type: {event_type}")
            
            print()  # Final newline after stream ends
            
    except requests.exceptions.HTTPError as e:
        logger.error(f"HTTP error occurred: {e}")
        logger.error(f"Response: {e.response.text if e.response else 'No response'}")
        sys.exit(1)
    except requests.exceptions.RequestException as e:
        logger.error(f"Request failed: {e}")
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(
        prog='forge-streaming',
        description='Streaming demo of the Forge API by Nous Research. Run with env var FORGE_API_KEY set.',
        epilog='For more information, see: https://forge-api.nousresearch.com/docs'
    )
    parser.add_argument(
        "-p", "--prompt",
        help="Your prompt.",
        type=str,
        required=True
    )
    parser.add_argument(
        "-r", "--reasoning-speed",
        help="The reasoning preset to use: fast/medium/slow. Defaults to medium.",
        default="medium",
        type=str,
        choices=["fast", "medium", "slow"],
    )
    args = parser.parse_args()
    
    # Get the API key from environment variable
    api_key = os.getenv("FORGE_API_KEY")
    if not api_key:
        logger.error("Please set env var FORGE_API_KEY to your personal API key.")
        sys.exit(1)
    
    stream_completion(
        prompt=args.prompt,
        reasoning_speed=args.reasoning_speed,
        api_key=api_key
    )


if __name__ == "__main__":
    main()
