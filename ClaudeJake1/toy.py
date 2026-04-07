import random

def roll_dice(sides=6):
    return random.randint(1, sides)

def main():
    print("Dice Roller")
    print("-----------")
    while True:
        entry = input("Enter number of sides (or 'q' to quit): ").strip()
        if entry.lower() == 'q':
            break
        try:
            sides = int(entry)
            result = roll_dice(sides)
            print(f"  Rolled a d{sides}: {result}")
        except ValueError:
            print("  Please enter a valid number.")

if __name__ == "__main__":
    main()
