"""
Seed trivia questions into Redis for game use.

Usage: python scripts/seed_questions.py
"""

import json
import redis

QUESTIONS = [
    # Programming
    {"question": "What year did the Berlin Wall fall?", "answer": "1989", "category": "history"},
    {"question": "What is the chemical symbol for gold?", "answer": "au", "category": "science"},
    {"question": "Which planet is closest to the Sun?", "answer": "mercury", "category": "science"},
    {"question": "What is the time complexity of binary search?", "answer": "o(log n)", "category": "programming"},
    {"question": "In what year was Python first released?", "answer": "1991", "category": "programming"},
    {"question": "What data structure uses LIFO ordering?", "answer": "stack", "category": "programming"},
    {"question": "What is the capital of Japan?", "answer": "tokyo", "category": "geography"},
    {"question": "How many bits are in a byte?", "answer": "8", "category": "programming"},
    {"question": "What is the largest ocean on Earth?", "answer": "pacific", "category": "geography"},
    {"question": "What protocol does the web primarily use?", "answer": "http", "category": "programming"},
    {"question": "What is the speed of light in km/s (rounded)?", "answer": "300000", "category": "science"},
    {"question": "Who painted the Mona Lisa?", "answer": "da vinci", "category": "history"},
    {"question": "What HTTP status code means 'Not Found'?", "answer": "404", "category": "programming"},
    {"question": "What gas do plants absorb from the atmosphere?", "answer": "carbon dioxide", "category": "science"},
    {"question": "What sorting algorithm has worst-case O(n^2) but is fast in practice?", "answer": "quicksort", "category": "programming"},
    {"question": "What does SQL stand for?", "answer": "structured query language", "category": "programming"},
    {"question": "What is the largest planet in our solar system?", "answer": "jupiter", "category": "science"},
    {"question": "Which data structure is used for BFS traversal?", "answer": "queue", "category": "programming"},
    {"question": "What does REST stand for?", "answer": "representational state transfer", "category": "programming"},
    {"question": "What is the most abundant gas in Earth's atmosphere?", "answer": "nitrogen", "category": "science"},
    {"question": "Who created Linux?", "answer": "linus torvalds", "category": "programming"},
    {"question": "What is the Big-O of accessing an element in a hash map?", "answer": "o(1)", "category": "programming"},
    {"question": "What year did World War II end?", "answer": "1945", "category": "history"},
    {"question": "What is the hardest natural substance?", "answer": "diamond", "category": "science"},
    {"question": "What port does HTTPS typically use?", "answer": "443", "category": "programming"},
    {"question": "Who wrote 'The Art of Computer Programming'?", "answer": "donald knuth", "category": "programming"},
    {"question": "What is the smallest prime number?", "answer": "2", "category": "science"},
    {"question": "What design pattern ensures a class has only one instance?", "answer": "singleton", "category": "programming"},
    {"question": "What is the tallest mountain on Earth?", "answer": "everest", "category": "geography"},
    {"question": "What language is Docker written in?", "answer": "go", "category": "programming"},
]


def main():
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    r.set("trivia:questions", json.dumps(QUESTIONS))
    print(f"Seeded {len(QUESTIONS)} trivia questions into Redis")

    # Also store by category
    categories = {}
    for q in QUESTIONS:
        cat = q["category"]
        if cat not in categories:
            categories[cat] = []
        categories[cat].append(q)

    for cat, qs in categories.items():
        r.set(f"trivia:questions:{cat}", json.dumps(qs))
        print(f"  {cat}: {len(qs)} questions")


if __name__ == "__main__":
    main()
