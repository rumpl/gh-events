package monitor

import (
	"bytes"
	"fmt"
	"maps"
	"strings"

	htmltomarkdown "github.com/JohannesKaufmann/html-to-markdown/v2"
	"github.com/yuin/goldmark/v2/extension"
	"github.com/yuin/goldmark/v2/parser"
	goldhtml "github.com/yuin/goldmark/v2/renderer/html"
	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"

	"github.com/rumpl/gh-events/internal/github/api"
)

// readableBody converts GitHub's mixed Markdown/HTML into inert Markdown.
// Parsing Markdown first protects literal code, including HTML examples. HTML
// is only an intermediate tree: it is never executed or loaded in a browser.
// In particular, details/summary wrappers are flattened, not their findings.
func readableBody(body string) (string, error) {
	if body == "" {
		return "", nil
	}
	var rendered bytes.Buffer
	source := []byte(body)
	markdownParser := parser.New(parser.WithExtensions(extension.NewGFMParser()))
	renderer := goldhtml.New(goldhtml.WithUnsafe(), goldhtml.WithExtensions(extension.NewGFMHTMLRenderer()))
	if err := renderer.Render(&rendered, source, markdownParser.Parse(source)); err != nil {
		return "", err
	}
	doc, err := html.Parse(&rendered)
	if err != nil {
		return "", err
	}
	var clean func(*html.Node)
	clean = func(parent *html.Node) {
		for node := parent.FirstChild; node != nil; {
			next := node.NextSibling
			remove := node.Type == html.CommentNode
			if node.Type == html.ElementNode {
				switch node.Data {
				case "script", "style", "template", "iframe", "object", "embed", "svg", "source", "video", "audio":
					remove = true
				}
				for _, attr := range node.Attr {
					if attr.Key == "hidden" || (attr.Key == "aria-hidden" && attr.Val == "true") {
						remove = true
					}
				}
				if node.Data == "img" {
					// Preserve supplied alt text without inferring severity or
					// fetching images. Empty decorative images vanish.
					var alt string
					for _, attr := range node.Attr {
						if attr.Key == "alt" {
							alt = attr.Val
						}
					}
					node.Type, node.Data, node.DataAtom = html.TextNode, alt, 0
				}
				// No attributes are needed except link targets and code languages.
				attrs := node.Attr[:0]
				for _, attr := range node.Attr {
					if (node.Data == "a" && attr.Key == "href") || (node.Data == "code" && attr.Key == "class") {
						attrs = append(attrs, attr)
					}
				}
				node.Attr = attrs
				if node.Data == "details" || node.Data == "summary" || node.Data == "picture" {
					node.Data, node.DataAtom = "div", atom.Div
				}
			}
			if remove {
				parent.RemoveChild(node)
			} else {
				clean(node)
			}
			node = next
		}
	}
	clean(doc)
	markdown, err := htmltomarkdown.ConvertNode(doc)
	if err != nil {
		return "", fmt.Errorf("converting GitHub content: %w", err)
	}
	return strings.TrimSpace(string(markdown)), nil
}

// normalizedEventData leaves routing, identity, state and unknown metadata
// untouched. Only the producer's known mixed-markup prose field is converted.
// Callers retain the original map outside the delivered agent payload.
func normalizedEventData(data map[string]any) (map[string]any, error) {
	out := maps.Clone(data)
	if body, ok := data["body"].(string); ok {
		clean, err := readableBody(body)
		if err != nil {
			return nil, err
		}
		out["body"] = clean
	}
	return out, nil
}

// ReadableSnapshot returns a copy of snap whose review and comment bodies are
// converted to inert Markdown.
func ReadableSnapshot(snap *api.Snapshot) (*api.Snapshot, error) {
	out := *snap
	out.Reviews = append([]api.Review(nil), snap.Reviews...)
	out.Comments = append([]api.Comment(nil), snap.Comments...)
	out.IssueComments = append([]api.Comment(nil), snap.IssueComments...)
	var err error
	for i := range out.Reviews {
		out.Reviews[i].Body, err = readableBody(out.Reviews[i].Body)
		if err != nil {
			return nil, err
		}
	}
	for i := range out.Comments {
		out.Comments[i].Body, err = readableBody(out.Comments[i].Body)
		if err != nil {
			return nil, err
		}
	}
	for i := range out.IssueComments {
		out.IssueComments[i].Body, err = readableBody(out.IssueComments[i].Body)
		if err != nil {
			return nil, err
		}
	}
	return &out, nil
}
