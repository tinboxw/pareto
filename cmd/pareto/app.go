package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var appCmd = &cobra.Command{
	Use:   "app",
	Short: "app management",
	Long:  `app management commands`,
	Run: func(cmd *cobra.Command, args []string) {
		if len(args) < 2 {
			fmt.Println("insufficient args")
			return
		}
	},
}

func appCmdCreate() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "create",
		Short: "create an app",
		Long:  `create an app with the given name`,
		Run: func(cmd *cobra.Command, args []string) {
			if cmd.Flag("name") == nil {
				fmt.Println("name is necessary")
				return
			}

			name := cmd.Flag("name").Value.String()

			if err := os.MkdirAll(name, 0755); err != nil {
				fmt.Println(err)
				return
			}

			fmt.Println(name)
		},
	}

	cmd.Flags().StringP("name", "n", "", "name of the app")
	_ = cmd.MarkFlagRequired("name")

	return cmd
}

func init() {
	appCmd.AddCommand(appCmdCreate())
	rootCmd.AddCommand(appCmd)
}
