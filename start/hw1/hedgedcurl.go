package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

var timeoutVal int

func init() {
	const (
		defaultTimeout = 15
		usage          = "set timeout for request"
	)
	flag.IntVar(&timeoutVal, "timeout", defaultTimeout, usage)
	flag.IntVar(&timeoutVal, "t", defaultTimeout, usage)
}

func renderUrl(url string) string {
	if strings.HasPrefix(url, "https://") || strings.HasPrefix(url, "http://") {
		return url
	}
	return "https://" + url
}

func renderResponse(resp http.Response) error {
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			return
		}
	}(resp.Body)
	fmt.Println(resp.Proto, " ", resp.Status)
	err := resp.Header.Write(os.Stdout)
	if err != nil {
		return err
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		fmt.Println("Error reading body ", err)
		return err
	}
	fmt.Println(string(b))
	return nil

}

func getWrapper(ctx context.Context, client http.Client, url string, ch chan<- http.Response) error {
	req, err := http.NewRequestWithContext(ctx, "GET", renderUrl(url), nil)

	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		err := resp.Body.Close()
		if err != nil {
			return err
		}
		return nil

	case ch <- *resp:
		return nil
	}

}

func processUrls(ctx context.Context, client http.Client, urls []string) error {

	ch := make(chan http.Response)
	errCh := make(chan int)

	for _, url := range urls {
		go func() {
			if err := getWrapper(ctx, client, url, ch); err != nil {
				select {
				case errCh <- 1:
					return

				case <-ctx.Done():
					return
				}
			}
		}()
	}

	for i := range len(urls) {
		select {
		case result := <-ch:
			err := renderResponse(result)
			if err != nil {
				return err
			}
			return nil

		case <-ctx.Done():
			return ctx.Err()

		case <-errCh:
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return ctx.Err()
			}
			if i+1 == len(urls) {
				fmt.Println("All requests returned error")
				return errors.New("all requests executed with error")
			}

		}
	}
	return nil
}

func startClient(ctx context.Context, urls []string, timeout int) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Second)

	defer cancel()

	client := http.Client{}

	if len(urls) == 0 {
		fmt.Println("No urls to request")
		return errors.New("empty url arguments")
	}

	err := processUrls(ctxWithTimeout, client, urls)

	return err

}

func main() {

	flag.Parse()
	urls := flag.Args()

	ctx := context.Background()
	err := startClient(ctx, urls, timeoutVal)

	if errors.Is(err, context.DeadlineExceeded) {
		os.Exit(228)
	} else if err != nil {
		os.Exit(1)
	}
}
