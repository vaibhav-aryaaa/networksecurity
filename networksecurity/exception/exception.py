import sys

from networksecurity.logging import logger


class NetworkSecurityException(Exception):
    """Wraps an error with the file name and line number where it happened."""

    def __init__(self, error_message, error_details: sys = None):
        super().__init__(str(error_message))
        self.error_message = error_message
        self.lineno = None
        self.file_name = None

        if error_details is not None:
            _, _, exc_tb = error_details.exc_info()
            if exc_tb is not None:
                self.lineno = exc_tb.tb_lineno
                self.file_name = exc_tb.tb_frame.f_code.co_filename

    def __str__(self):
        return "Error occured in python script name [{}] line number [{}] error message [{}]".format(
            self.file_name, self.lineno, str(self.error_message)
        )


if __name__ == "__main__":
    try:
        logger.logging.info("ENTER THE TRY BLOCK")
        a = 1 / 0
        print("this will not be printed", a)
    except Exception as e:
        raise NetworkSecurityException(e, sys)
