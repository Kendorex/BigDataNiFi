import argparse


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("setup", "produce", "check"))
    command = parser.parse_args().command
    if command == "setup":
        from nifi_flow import setup_nifi
        from metabase_setup import setup_metabase
        setup_nifi()
        setup_metabase()
    elif command == "produce":
        from producer import produce
        produce()
    else:
        from verify import verify
        verify()


if __name__ == "__main__":
    main()
