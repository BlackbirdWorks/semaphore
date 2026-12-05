package events

import (
	"fmt"
	"reflect"
	"text/template"
	"text/template/parse"

	"github.com/blackbirdworks/semaphore/exporter"
)

// formattedDate is the one field a template reads that is not a field of the event: the formatting adds it.
const formattedDate = "FormattedDate"

// checkTemplate checks the CSV template or the log format of an exporter statically: the template must parse, and
// every field it reads from the event must be an exported field or method of the event type of the exporter (or the
// formatted date). The template is never executed, so a template that is valid on real events is not rejected
// because of the data of a probe.
//
// The rule: the references are checked where the dot is the event, that is in the main template, in the condition of
// an if, the pipeline of a with or a range, and the else branches of all three; and after the root variable
// ($.Field). Inside the body of a with or a range the dot is the value of its pipeline, whatever its type: the body is
// not checked, nor are the bodies of defined templates, the fields read through other variables, map keys and
// results of function calls. What cannot be resolved statically is accepted.
func checkTemplate(field, text, eventType string) error {
	if text == "" {
		return nil
	}

	tmpl, err := template.New(field).Parse(text)
	if err != nil {
		return settingsError(field, fmt.Sprintf("is not a valid template: %v", err))
	}

	event := reflect.TypeFor[*exporter.FeatureEvent]()

	kind := EventTypeFeature

	switch eventType {
	case EventTypeTracking:
		event = reflect.TypeFor[*exporter.TrackingEvent]()
		kind = EventTypeTracking
	case EventTypeUsage:
		event = reflect.TypeFor[*exporter.UsageEvent]()
		kind = EventTypeUsage
	}

	if tmpl.Tree == nil || tmpl.Tree.Root == nil {
		return nil
	}

	checker := &fieldChecker{event: event}
	checker.walk(tmpl.Tree.Root, true)

	if checker.unknown != "" {
		return settingsError(
			field,
			fmt.Sprintf("reads the field %s, which a %s event does not have", checker.unknown, kind),
		)
	}

	return nil
}

// fieldChecker walks a parse tree and keeps the first field of the event that does not exist.
type fieldChecker struct {
	event   reflect.Type
	unknown string
}

func (c *fieldChecker) has(name string) bool {
	if name == formattedDate {
		return true
	}

	if _, ok := c.event.MethodByName(name); ok {
		return true
	}

	_, ok := c.event.Elem().FieldByName(name)

	return ok
}

// check records the field when the dot is the event and the event has no such field.
func (c *fieldChecker) check(dotIsEvent bool, name string) {
	if dotIsEvent && c.unknown == "" && !c.has(name) {
		c.unknown = name
	}
}

// walk visits the node; dotIsEvent says whether the dot is the event there.
func (c *fieldChecker) walk(node parse.Node, dotIsEvent bool) {
	switch typed := node.(type) {
	case *parse.ListNode:
		if typed == nil {
			return
		}

		for _, item := range typed.Nodes {
			c.walk(item, dotIsEvent)
		}
	case *parse.ActionNode:
		c.walk(typed.Pipe, dotIsEvent)
	case *parse.IfNode:
		c.branch(&typed.BranchNode, dotIsEvent, true)
	case *parse.WithNode:
		c.branch(&typed.BranchNode, dotIsEvent, false)
	case *parse.RangeNode:
		c.branch(&typed.BranchNode, dotIsEvent, false)
	case *parse.TemplateNode:
		if typed.Pipe != nil {
			c.walk(typed.Pipe, dotIsEvent)
		}
	default:
		c.walkValue(node, dotIsEvent)
	}
}

// walkValue visits the nodes that hold a value: pipelines, commands, fields, variables and chains.
func (c *fieldChecker) walkValue(node parse.Node, dotIsEvent bool) {
	switch typed := node.(type) {
	case *parse.PipeNode:
		if typed == nil {
			return
		}

		for _, cmd := range typed.Cmds {
			c.walk(cmd, dotIsEvent)
		}
	case *parse.CommandNode:
		for _, arg := range typed.Args {
			c.walk(arg, dotIsEvent)
		}
	case *parse.FieldNode:
		c.check(dotIsEvent, typed.Ident[0])
	case *parse.VariableNode:
		// $.Field is a field of the root, which is the event; any other variable is not resolved
		if typed.Ident[0] == "$" && len(typed.Ident) > 1 {
			c.check(true, typed.Ident[1])
		}
	case *parse.ChainNode:
		// (pipeline).Field: the pipeline is checked, the field applies to its result
		c.walk(typed.Node, dotIsEvent)
	}
}

// branch visits the pipeline and the branches of if, with and range. The body of an if keeps the dot; the body of a
// with or a range has the value of the pipeline as its dot, so it is not checked; the else branch keeps the dot.
func (c *fieldChecker) branch(n *parse.BranchNode, dotIsEvent, bodyKeepsDot bool) {
	c.walk(n.Pipe, dotIsEvent)
	c.walk(n.List, dotIsEvent && bodyKeepsDot)

	if n.ElseList != nil {
		c.walk(n.ElseList, dotIsEvent)
	}
}
